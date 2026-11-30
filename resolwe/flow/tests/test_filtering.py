# pylint: disable=missing-docstring
import asyncio
import datetime
import importlib
import threading
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, call, patch

from asgiref.sync import async_to_sync
from django.contrib.auth import get_user_model
from django.contrib.auth.models import Group
from django.contrib.postgres.search import SearchQuery
from django.core.management import call_command
from django.db import DatabaseError, connection, transaction
from django.db.models import Case, Value, When
from django.test import SimpleTestCase
from django.urls import reverse
from django.utils.timezone import get_current_timezone
from rest_framework import status
from rest_framework.test import APIClient, APIRequestFactory, force_authenticate

from resolwe.flow.managers.listener.listener import (
    ExecutorListener,
    ListenerProtocol,
)
from resolwe.flow.models import (
    AnnotationField,
    Collection,
    Data,
    DescriptorSchema,
    Entity,
    EntitySearchQueue,
    Process,
    Relation,
    RelationType,
)
from resolwe.flow.models.annotations import (
    AnnotationGroup,
    AnnotationType,
    AnnotationValue,
)
from resolwe.flow.models.entity import (
    entity_search_queue_backlog,
    rebuild_entity_search,
)
from resolwe.flow.views import (
    CollectionViewSet,
    DataViewSet,
    DescriptorSchemaViewSet,
    EntityViewSet,
    ProcessViewSet,
    RelationViewSet,
)
from resolwe.observers import signals as observer_signals
from resolwe.permissions.models import Permission, get_anonymous_user
from resolwe.test import TestCase, TransactionTestCase

factory = APIRequestFactory()


class BaseViewSetFiltersTest(TestCase):
    @classmethod
    def setUpTestData(cls):
        user_model = get_user_model()
        cls.admin = user_model.objects.create_superuser(
            username="admin",
            email="admin@test.com",
            password="admin",
            first_name="James",
            last_name="Smith",
        )
        cls.contributor = user_model.objects.create_user(
            username="contributor",
            email="contributor@test.com",
            first_name="Joe",
            last_name="Miller",
        )
        cls.user = user_model.objects.create_user(
            username="normal_user",
            email="user@test.com",
            first_name="John",
            last_name="Williams",
        )
        cls.group = Group.objects.create(name="Test group")

    def setUp(self):
        self.viewset = self.viewset_class.as_view(
            actions={
                "get": "list",
            }
        )

    def _check_filter(
        self, query_args, expected, expected_status_code=status.HTTP_200_OK, user=None
    ):
        """Check that query_args filter to expected queryset."""
        request = factory.get("/", query_args, format="json")
        force_authenticate(request, user or self.admin)
        response = self.viewset(request)

        if status.is_success(response.status_code):
            self.assertEqual(len(response.data), len(expected))
            self.assertCountEqual(
                [item.pk for item in expected],
                [item["id"] for item in response.data],
            )
        else:
            self.assertEqual(response.status_code, expected_status_code)
            response.render()

        return response


class CollectionViewSetFiltersTest(BaseViewSetFiltersTest):
    @classmethod
    def setUpTestData(cls):
        super().setUpTestData()

        cls.descriptor_schema = DescriptorSchema.objects.create(
            slug="test-schema",
            version="1.0.0",
            contributor=cls.contributor,
            schema=[
                {
                    "name": "company",
                    "group": [
                        {
                            "name": "name",
                            "type": "basic:string:",
                            "required": False,
                        },
                        {
                            "name": "departments",
                            "type": "list:basic:string:",
                            "required": False,
                        },
                    ],
                }
            ],
        )

        cls.collections = [
            Collection.objects.create(
                name="Test collection 0",
                slug="test-collection-0",
                contributor=cls.contributor,
                description="My description!",
                descriptor_schema=cls.descriptor_schema,
                descriptor={
                    "company": {
                        "name": "Genialis",
                        "departments": ["engineering", "operations"],
                    }
                },
                tags=["first-tag"],
            ),
            Collection.objects.create(
                name="Test collection 1",
                slug="test-collection-1",
                contributor=cls.contributor,
                description="My favourite test collection",
                descriptor_schema=cls.descriptor_schema,
                tags=["first-tag", "second-tag"],
            ),
            Collection.objects.create(
                name="User test collection",
                slug="user-collection",
                contributor=cls.user,
                description="User's description",
                tags=["second-tag"],
            ),
            Collection.objects.create(
                name="Public test collection",
                slug="public-collection",
                contributor=cls.admin,
            ),
        ]

        cls.entity1 = Entity.objects.create(
            contributor=cls.contributor, collection=cls.collections[1]
        )
        cls.entity2 = Entity.objects.create(
            contributor=cls.contributor, collection=cls.collections[2]
        )
        cls.entity3 = Entity.objects.create(
            contributor=cls.contributor, collection=cls.collections[2]
        )
        cls.entity1.save()
        cls.entity2.save()
        cls.entity3.save()

        tzone = get_current_timezone()
        cls.collections[0].created = datetime.datetime(2016, 7, 30, 0, 59, tzinfo=tzone)
        cls.collections[0].save()
        cls.collections[1].created = datetime.datetime(2016, 7, 30, 1, 59, tzinfo=tzone)
        cls.collections[1].save()
        cls.collections[2].created = datetime.datetime(2016, 7, 30, 2, 59, tzinfo=tzone)
        cls.collections[2].save()

        cls.collections[0].set_permission(Permission.OWNER, cls.admin)
        cls.collections[0].set_permission(Permission.VIEW, cls.user)
        cls.collections[1].set_permission(Permission.OWNER, cls.admin)
        cls.collections[1].set_permission(Permission.VIEW, cls.user)
        cls.collections[2].set_permission(Permission.OWNER, cls.user)
        cls.collections[2].set_permission(Permission.OWNER, cls.group)
        cls.collections[3].set_permission(Permission.VIEW, get_anonymous_user())

        cls.viewset_class = CollectionViewSet

    def test_filter_id(self):
        self._check_filter({"id": self.collections[0].pk}, [self.collections[0]])
        self._check_filter({"id": "420"}, [])
        self._check_filter(
            {"id__in": "{},{}".format(self.collections[0].pk, self.collections[1].pk)},
            self.collections[:2],
        )
        self._check_filter({"id__gt": self.collections[0].pk}, self.collections[1:])

    def test_filter_slug(self):
        self._check_filter({"slug": "test-collection-0"}, [self.collections[0]])
        self._check_filter(
            {"slug__in": "test-collection-1,user-collection"}, self.collections[1:3]
        )

    def test_filter_name(self):
        self._check_filter({"name": "Test collection 1"}, [self.collections[1]])
        self._check_filter({"name": "Test collection"}, [])

        self._check_filter({"name__iexact": "test collection 1"}, [self.collections[1]])

        self._check_filter(
            {"name__startswith": "Test collection"}, self.collections[:2]
        )
        self._check_filter(
            {"name__istartswith": "test collection"}, self.collections[:2]
        )

        self._check_filter({"name__contains": "test"}, self.collections[2:])
        self._check_filter({"name__icontains": "test"}, self.collections)

    def test_filter_description(self):
        self._check_filter(
            {"description__icontains": "Favourite"}, [self.collections[1]]
        )
        self._check_filter({"description__contains": "Favourite"}, [])
        self._check_filter({"description__contains": 420}, [])

    def test_filter_descriptor_schema(self):
        self._check_filter(
            {"descriptor_schema": str(self.descriptor_schema.pk)}, self.collections[:2]
        )
        self._check_filter({"descriptor_schema": "999999"}, [])

    def test_mixed_descriptor_schema_version(self):
        """Test processes with mixed descriptor schema versions are shown.

        When multiple data objects with different versions of the descriptor schema
        with same slug are in the filter result both process versions must be returned.
        """
        descriptor_schema = DescriptorSchema.objects.create(
            slug="test-schema",
            version="1.4.2",
            contributor=self.contributor,
            schema=[
                {
                    "name": "company",
                    "group": [
                        {
                            "name": "name",
                            "type": "basic:string:",
                            "required": False,
                        },
                        {
                            "name": "departments",
                            "type": "list:basic:string:",
                            "required": False,
                        },
                    ],
                }
            ],
        )
        Collection.objects.create(
            contributor=self.contributor, descriptor_schema=descriptor_schema
        ),
        request = factory.get("/", {}, format="json")
        force_authenticate(request, self.admin)
        response = self.viewset(request)
        self.assertSetEqual(
            {"1.0.0", "1.4.2"},
            {
                entry["descriptor_schema"]["version"]
                for entry in response.data
                if entry["descriptor_schema"] is not None
            },
        )

    def test_filter_tags(self):
        self._check_filter({"tags": "first-tag"}, self.collections[:2])
        self._check_filter({"tags": "first-tag,second-tag"}, [self.collections[1]])

    def test_filter_contributor(self):
        self._check_filter(
            {"contributor": str(self.contributor.pk)}, self.collections[:2]
        )
        self._check_filter(
            {"contributor__in": "{},{}".format(self.contributor.pk, self.user.pk)},
            self.collections[:3],
        )

    def test_filter_owners(self):
        self._check_filter({"owners": str(self.admin.pk)}, self.collections[:2])
        self._check_filter({"owners": "999999"}, [])

    def test_filter_contributor_name(self):
        # Filter by first name.
        self._check_filter({"contributor_name": "Joe"}, self.collections[:2])
        # Filter by last name.
        self._check_filter({"contributor_name": "Miller"}, self.collections[:2])
        # Filter by username.
        self._check_filter({"contributor_name": "contributor"}, self.collections[:2])
        # Filter by combination of first and last name.
        self._check_filter({"contributor_name": "John Williams"}, [self.collections[2]])

    def test_filter_owners_name(self):
        # Filter by first name.
        self._check_filter({"owners_name": "James"}, self.collections[:2])
        # Filter by last name.
        self._check_filter({"owners_name": "Smith"}, self.collections[:2])
        # Filter by username.
        self._check_filter({"owners_name": "admin"}, self.collections[:2])
        # Filter by combination of first and last name.
        self._check_filter({"owners_name": "John Williams"}, [self.collections[2]])

    def test_filter_permission(self):
        self._check_filter(
            {"permission": "edit"}, [self.collections[2]], user=self.user
        )
        self._check_filter(
            {"permission": "view"},
            self.collections,
            user=self.user,
        )
        self._check_filter(
            {"permission": "owner"}, [self.collections[2]], user=self.user
        )

    def test_filter_created(self):
        self._check_filter({"created": "2016-07-30T00:59:00"}, self.collections[:1])
        self._check_filter({"created__gt": "2016-07-30T01:59:00"}, self.collections[2:])
        self._check_filter(
            {"created__gte": "2016-07-30T01:59:00"}, self.collections[1:]
        )
        self._check_filter({"created__lt": "2016-07-30T01:59:00"}, self.collections[:1])
        self._check_filter(
            {"created__lte": "2016-07-30T01:59:00"}, self.collections[:2]
        )

    def test_filter_modified(self):
        self._check_filter(
            {"modified": self.collections[0].modified.isoformat()}, self.collections[:1]
        )
        self._check_filter(
            {"modified__gt": self.collections[1].modified.isoformat()},
            self.collections[2:3],
        )
        self._check_filter(
            {"modified__gte": self.collections[1].modified.isoformat()},
            self.collections[1:3],
        )
        self._check_filter(
            {"modified__lt": self.collections[1].modified.isoformat()},
            self.collections[:1] + [self.collections[3]],
        )
        self._check_filter(
            {"modified__lte": self.collections[1].modified.isoformat()},
            self.collections[:2] + [self.collections[3]],
        )

    def test_filter_text(self):
        # By name.
        self._check_filter({"text": "Test collection 1"}, [self.collections[1]])
        self._check_filter({"text": "Test"}, self.collections)
        self._check_filter({"text": "test"}, self.collections)
        self._check_filter({"text": "user"}, [self.collections[2]])

        # Test unaccented search.
        self._check_filter({"text": "Tešt čollećtion 1"}, [self.collections[1]])

        accented_collection = Collection.objects.create(
            name="Böhm", contributor=self.admin
        )
        accented_collection.set_permission(Permission.VIEW, self.user)
        self._check_filter({"text": "Bohm"}, [accented_collection])
        self._check_filter({"text": "Böhm"}, [accented_collection])
        accented_collection.delete()

        # By contributor.
        self._check_filter({"text": "joe"}, self.collections[:2])
        self._check_filter({"text": "Miller"}, self.collections[:2])

        # By owner.
        self._check_filter(
            {"text": "james"}, self.collections[:2] + [self.collections[3]]
        )
        self._check_filter(
            {"text": "Smith"}, self.collections[:2] + [self.collections[3]]
        )

        # By description.
        self._check_filter(
            {"text": "description"}, [self.collections[0], self.collections[2]]
        )
        self._check_filter({"text": "my"}, self.collections[:2])
        self._check_filter({"text": "my description"}, [self.collections[0]])
        self._check_filter({"text": "user"}, [self.collections[2]])

        # By descriptor.
        self._check_filter({"text": "genialis"}, [self.collections[0]])
        self._check_filter({"text": "engineering"}, [self.collections[0]])

        # By mixed fields.
        self._check_filter({"text": "test joe"}, self.collections[:2])
        self._check_filter({"text": "joe my description"}, [self.collections[0]])

        # Check that changes are applied immediately.
        self.collections[0].name = "Awesome new name"
        self.collections[0].save()

        self._check_filter({"text": "awesome"}, [self.collections[0]])

    def test_filter_mixed(self):
        self._check_filter(
            {"name": "Test collection 0", "owners_name": "James Smith"},
            [self.collections[0]],
        )
        self._check_filter(
            {"text": "collection 0", "owners_name": "James Smith"},
            [self.collections[0]],
        )

    def test_order_by_relevance(self):
        result = self._check_filter({"text": "test collection"}, self.collections)
        self.assertEqual(result.data[0]["id"], self.collections[1].pk)

        # Make another collection more important.
        collection = self.collections[2]
        collection.description = "This is test collection. My test collection rocks."
        collection.save()

        result = self._check_filter({"text": "test collection"}, self.collections)
        self.assertEqual(result.data[0]["id"], self.collections[2].pk)

        # Check BAD_REQUEST status code is returned when full-text search and ordering
        # are used at the same time.
        result = self._check_filter(
            {"text": "test collection", "ordering": "id"},
            self.collections,
            expected_status_code=status.HTTP_400_BAD_REQUEST,
        )
        self.assertContains(
            result,
            (
                "Ordering by full text search rank and other fields (id) is not "
                "supported."
            ),
            status_code=status.HTTP_400_BAD_REQUEST,
        )

    def test_filter_entity_count(self):
        self._check_filter(
            {"entity_count": 0}, [self.collections[0], self.collections[3]]
        )
        self._check_filter({"entity_count": 2}, [self.collections[2]])
        self._check_filter({"entity_count__gt": 1}, [self.collections[2]])
        self._check_filter(
            {"entity_count__lt": 1}, [self.collections[0], self.collections[3]]
        )
        self._check_filter(
            {"entity_count__gte": 1}, [self.collections[1], self.collections[2]]
        )
        self._check_filter(
            {"entity_count__lte": 1},
            [self.collections[0], self.collections[1], self.collections[3]],
        )

    def test_filter_group(self):
        self._check_filter({"group": self.group.pk}, [self.collections[2]])

    def test_filter_shared_with_me(self):
        self._check_filter(
            {"shared_with_me": True}, self.collections[:3], user=self.user
        )
        self._check_filter(
            {"shared_with_me": False}, [self.collections[3]], user=self.user
        )


class EntityViewSetFiltersTest(BaseViewSetFiltersTest):
    @classmethod
    def setUpTestData(cls):
        super().setUpTestData()

        cls.descriptor_schema = DescriptorSchema.objects.create(
            slug="test-schema",
            version="1.0.0",
            contributor=cls.contributor,
            schema=[
                {
                    "name": "company",
                    "group": [
                        {
                            "name": "name",
                            "type": "basic:string:",
                            "required": False,
                        },
                        {
                            "name": "departments",
                            "type": "list:basic:string:",
                            "required": False,
                        },
                    ],
                }
            ],
        )

        cls.collection1 = Collection.objects.create(
            name="My collection",
            slug="my-collection",
            contributor=cls.contributor,
        )

        cls.collection2 = Collection.objects.create(
            name="Other collection",
            slug="other-collection",
            contributor=cls.contributor,
        )

        cls.entities = [
            Entity.objects.create(
                name="Test entity 0",
                slug="test-entity-0",
                contributor=cls.contributor,
                collection=cls.collection1,
                description="My description!",
                tags=["first-tag"],
            ),
            Entity.objects.create(
                name="Test entity 1",
                slug="test-entity-1",
                contributor=cls.contributor,
                collection=cls.collection2,
                tags=["first-tag", "second-tag"],
                description="My favourite test entity",
            ),
            Entity.objects.create(
                name="User test entity",
                slug="user-entity",
                contributor=cls.user,
                description="User's description",
                tags=["second-tag"],
            ),
            Entity.objects.create(
                name="Public test entity",
                slug="public-entity",
                contributor=cls.user,
            ),
        ]

        cls.rel_type = RelationType.objects.create(name="series", ordered=True)
        cls.relation1 = Relation.objects.create(
            type=cls.rel_type, collection=cls.collection1, contributor=cls.contributor
        )
        cls.relation1.entities.set(cls.entities[:1])
        cls.relation1.save()
        cls.relation2 = Relation.objects.create(
            type=cls.rel_type, collection=cls.collection2, contributor=cls.contributor
        )
        cls.relation2.entities.set(cls.entities[1:])
        cls.relation2.save()

        tzone = get_current_timezone()
        cls.entities[0].created = datetime.datetime(2016, 7, 30, 0, 59, tzinfo=tzone)
        cls.entities[0].save()
        cls.entities[1].created = datetime.datetime(2016, 7, 30, 1, 59, tzinfo=tzone)
        cls.entities[1].save()
        cls.entities[2].created = datetime.datetime(2016, 7, 30, 2, 59, tzinfo=tzone)
        cls.entities[2].save()

        cls.collection1.set_permission(Permission.OWNER, cls.admin)
        cls.collection1.set_permission(Permission.VIEW, cls.user)
        cls.collection2.set_permission(Permission.OWNER, cls.admin)
        cls.collection2.set_permission(Permission.VIEW, cls.user)
        cls.entities[2].set_permission(Permission.OWNER, cls.user)
        cls.entities[2].set_permission(Permission.VIEW, cls.group)
        cls.entities[3].set_permission(Permission.VIEW, get_anonymous_user())

        cls.viewset_class = EntityViewSet

    def test_filter_id(self):
        self._check_filter({"id": self.entities[0].pk}, [self.entities[0]])
        self._check_filter({"id": "420"}, [])
        self._check_filter(
            {"id__in": "{},{}".format(self.entities[0].pk, self.entities[1].pk)},
            self.entities[:2],
        )
        self._check_filter({"id__gt": str(self.entities[0].pk)}, self.entities[1:])

    def test_filter_slug(self):
        self._check_filter({"slug": "test-entity-0"}, [self.entities[0]])
        self._check_filter(
            {"slug__in": "test-entity-1,user-entity"}, self.entities[1:3]
        )

    def test_filter_name(self):
        self._check_filter({"name": "Test entity 1"}, [self.entities[1]])
        self._check_filter({"name": "Test entity"}, [])

        self._check_filter({"name__iexact": "test entity 1"}, [self.entities[1]])

        self._check_filter({"name__startswith": "Test entity"}, self.entities[:2])
        self._check_filter({"name__istartswith": "test entity"}, self.entities[:2])

        self._check_filter({"name__contains": "test"}, self.entities[2:])
        self._check_filter({"name__icontains": "test"}, self.entities)

    def test_filter_description(self):
        self._check_filter({"description__icontains": "Favourite"}, [self.entities[1]])
        self._check_filter({"description__contains": "Favourite"}, [])
        self._check_filter({"description__contains": "420"}, [])

    def test_filter_tags(self):
        self._check_filter({"tags": "first-tag"}, self.entities[:2])
        self._check_filter({"tags": "first-tag,second-tag"}, [self.entities[1]])

    def test_filter_contributor(self):
        self._check_filter({"contributor": str(self.contributor.pk)}, self.entities[:2])
        self._check_filter(
            {"contributor__in": "{},{}".format(self.contributor.pk, self.user.pk)},
            self.entities,
        )

    def test_filter_owners(self):
        self._check_filter({"owners": str(self.admin.pk)}, self.entities[:2])
        self._check_filter({"owners": "999999"}, [])

    def test_filter_contributor_name(self):
        # Filter by first name.
        self._check_filter({"contributor_name": "Joe"}, self.entities[:2])
        # Filter by last name.
        self._check_filter({"contributor_name": "Miller"}, self.entities[:2])
        # Filter by username.
        self._check_filter({"contributor_name": "contributor"}, self.entities[:2])
        # Filter by combination of first and last name.
        self._check_filter({"contributor_name": "John Williams"}, self.entities[2:])

    def test_filter_owners_name(self):
        # Filter by first name.
        self._check_filter({"owners_name": "James"}, self.entities[:2])
        # Filter by last name.
        self._check_filter({"owners_name": "Smith"}, self.entities[:2])
        # Filter by username.
        self._check_filter({"owners_name": "admin"}, self.entities[:2])
        # Filter by combination of first and last name.
        self._check_filter({"owners_name": "John Williams"}, [self.entities[2]])

    def test_filter_permission(self):
        self._check_filter({"permission": "edit"}, [self.entities[2]], user=self.user)
        self._check_filter(
            {"permission": "view"},
            self.entities,
            user=self.user,
        )
        self._check_filter({"permission": "owner"}, [self.entities[2]], user=self.user)

    def test_filter_created(self):
        self._check_filter({"created": "2016-07-30T00:59:00"}, self.entities[:1])
        self._check_filter({"created__gt": "2016-07-30T01:59:00"}, self.entities[2:])
        self._check_filter({"created__gte": "2016-07-30T01:59:00"}, self.entities[1:])
        self._check_filter({"created__lt": "2016-07-30T01:59:00"}, self.entities[:1])
        self._check_filter({"created__lte": "2016-07-30T01:59:00"}, self.entities[:2])

    def test_filter_modified(self):
        self._check_filter(
            {"modified": self.entities[0].modified.isoformat()}, self.entities[:1]
        )
        self._check_filter(
            {"modified__gt": self.entities[1].modified.isoformat()}, [self.entities[2]]
        )
        self._check_filter(
            {"modified__gte": self.entities[1].modified.isoformat()}, self.entities[1:3]
        )
        self._check_filter(
            {"modified__lt": self.entities[1].modified.isoformat()},
            self.entities[:1] + [self.entities[3]],
        )
        self._check_filter(
            {"modified__lte": self.entities[1].modified.isoformat()},
            self.entities[:2] + [self.entities[3]],
        )

    def test_filter_collection(self):
        self._check_filter({"collection": str(self.collection1.pk)}, [self.entities[0]])
        self._check_filter(
            {
                "collection__in": "{},{}".format(
                    self.collection1.pk, self.collection2.pk
                )
            },
            self.entities[:2],
        )
        self._check_filter({"collection": "999999"}, [])
        self._check_filter(
            {"collection__in": "{},{}".format(self.collection1.pk, "999999")},
            self.entities[:1],
        )
        self._check_filter(
            {"collection__isnull": True},
            self.entities[2:],
        )

    def test_filter_collection_name(self):
        self._check_filter({"collection__name": "My collection"}, [self.entities[0]])
        self._check_filter(
            {"collection__name__icontains": "Collection"}, self.entities[:2]
        )

    def test_filter_collection_slug(self):
        self._check_filter({"collection__slug": "my-collection"}, [self.entities[0]])
        self._check_filter(
            {"collection__slug__in": "my-collection,other-collection"},
            self.entities[:2],
        )

    def test_filter_text(self):
        # By name.
        self._check_filter({"text": "Test entity 1"}, [self.entities[1]])
        self._check_filter({"text": "Test"}, self.entities)
        self._check_filter({"text": "test"}, self.entities)
        self._check_filter({"text": "user"}, self.entities[2:])

        # By contributor.
        self._check_filter({"text": "joe"}, self.entities[:2])
        self._check_filter({"text": "Miller"}, self.entities[:2])

        # By owner.
        self._check_filter({"text": "james"}, self.entities[:2])
        self._check_filter({"text": "Smith"}, self.entities[:2])

        # By description.
        self._check_filter(
            {"text": "description"}, [self.entities[0], self.entities[2]]
        )
        self._check_filter({"text": "my"}, self.entities[:2])
        self._check_filter({"text": "my description"}, [self.entities[0]])
        self._check_filter({"text": "user"}, self.entities[2:])

        # By mixed fields.
        self._check_filter({"text": "test joe"}, self.entities[:2])
        self._check_filter({"text": "joe my description"}, [self.entities[0]])

        # Check that changes are applied immediately.
        self.entities[0].name = "Awesome new name"
        self.entities[0].save()

        self._check_filter({"text": "awesome"}, [self.entities[0]])

    def test_filter_mixed(self):
        self._check_filter(
            {"name": "Test entity 0", "owners_name": "James Smith"}, [self.entities[0]]
        )
        self._check_filter(
            {"text": "entity 0", "owners_name": "James Smith"}, [self.entities[0]]
        )

    def test_order_by_relevance(self):
        result = self._check_filter({"text": "test entity"}, self.entities)
        self.assertEqual(result.data[0]["id"], self.entities[1].pk)

        # Make another entity more important.
        entity = self.entities[2]
        entity.description = "This is test entity. My test entity rocks."
        entity.save()

        result = self._check_filter({"text": "test entity"}, self.entities)
        self.assertEqual(result.data[0]["id"], self.entities[2].pk)

        # Check BAD_REQUEST status code is returned when full-text search and ordering
        # are used at the same time.
        result = self._check_filter(
            {"text": "test entity", "ordering": "id"},
            self.entities,
            expected_status_code=status.HTTP_400_BAD_REQUEST,
        )
        self.assertContains(
            result,
            (
                "Ordering by full text search rank and other fields (id) is not "
                "supported."
            ),
            status_code=status.HTTP_400_BAD_REQUEST,
        )

    def _create_annotation_field(self, name, vocabulary=None):
        group, _ = AnnotationGroup.objects.get_or_create(
            name="biospecimen", defaults={"label": "Biospecimen", "sort_order": 1}
        )
        return AnnotationField.objects.create(
            name=name,
            label=name.capitalize(),
            type=AnnotationType.STRING.value,
            sort_order=group.fields.count() + 1,
            group=group,
            vocabulary=vocabulary,
        )

    def _set_annotations(self, entity, annotations):
        """Set the annotations and rebuild the queued search vectors."""
        entity.update_annotations(annotations, self.contributor)
        rebuild_entity_search()

    def test_filter_text_annotation_value(self):
        self._create_annotation_field("organ")
        self.entities[0].update_annotations(
            {"biospecimen.organ": "pancreas"}, self.contributor
        )
        # Writers only queue the entity, the search vector is rebuilt later.
        self._check_filter({"text": "pancreas"}, [])
        self.assertEqual(
            list(EntitySearchQueue.objects.values_list("entity_id", flat=True)),
            [self.entities[0].pk],
        )

        rebuild_entity_search()
        self._check_filter({"text": "pancreas"}, [self.entities[0]])
        self.assertFalse(EntitySearchQueue.objects.exists())
        # Entities without annotations still have a search vector.
        self.assertFalse(Entity.objects.filter(search__isnull=True).exists())

    def test_filter_text_annotation_vocabulary(self):
        self._create_annotation_field("tissue", vocabulary={"LNG": "Lung tissue"})
        self._set_annotations(self.entities[1], {"biospecimen.tissue": "LNG"})

        # Both the label and the vocabulary value are searchable.
        self._check_filter({"text": "lung"}, [self.entities[1]])
        self._check_filter({"text": "LNG"}, [self.entities[1]])

    def test_filter_text_annotation_changes(self):
        self._create_annotation_field("organ")
        self._create_annotation_field("disease")
        # Two values of one entity are written in one call.
        self._set_annotations(
            self.entities[0],
            {"biospecimen.organ": "pancreas", "biospecimen.disease": "carcinoma"},
        )
        self._check_filter({"text": "pancreas carcinoma"}, [self.entities[0]])

        # Changed value: the old value is no longer found, the new one is.
        self._set_annotations(self.entities[0], {"biospecimen.organ": "liver"})
        self._check_filter({"text": "pancreas"}, [])
        self._check_filter({"text": "liver"}, [self.entities[0]])

        # Deleted value.
        self._set_annotations(self.entities[0], {"biospecimen.organ": None})
        self._check_filter({"text": "liver"}, [])
        self._check_filter({"text": "carcinoma"}, [self.entities[0]])

    def test_filter_text_annotation_vocabulary_label_change(self):
        field = self._create_annotation_field(
            "tissue", vocabulary={"LNG": "Lung tissue"}
        )
        self._set_annotations(self.entities[0], {"biospecimen.tissue": "LNG"})
        self._set_annotations(self.entities[1], {"biospecimen.tissue": "LNG"})

        # The labels of both entities change in one statement.
        field.vocabulary = {"LNG": "Pulmonary"}
        field.save()
        rebuild_entity_search()

        self._check_filter({"text": "pulmonary"}, self.entities[:2])
        self._check_filter({"text": "lung"}, [])

    def test_filter_text_annotation_list_create(self):
        field = self._create_annotation_field("organ")
        self._set_annotations(self.entities[0], {"biospecimen.organ": "pancreas"})
        self._set_annotations(self.entities[1], {"biospecimen.organ": "kidney"})

        # One request replaces the value of one entity and deletes the other.
        client = APIClient()
        client.force_authenticate(self.admin)
        response = client.post(
            reverse("resolwe-api:annotationvalue-list"),
            [
                {"entity": self.entities[0].pk, "field": field.pk, "value": "liver"},
                {"entity": self.entities[1].pk, "field": field.pk, "value": None},
            ],
            format="json",
        )
        self.assertEqual(response.status_code, status.HTTP_201_CREATED)
        rebuild_entity_search()

        self._check_filter({"text": "liver"}, [self.entities[0]])
        self._check_filter({"text": "pancreas"}, [])
        self._check_filter({"text": "kidney"}, [])

    def test_annotation_update_without_search_change_queues_nothing(self):
        self._create_annotation_field("organ")
        self._set_annotations(self.entities[0], {"biospecimen.organ": "pancreas"})

        AnnotationValue.objects.filter(entity=self.entities[0]).update(
            contributor=self.admin
        )

        self.assertFalse(EntitySearchQueue.objects.exists())

    def test_rebuild_entity_search_queue(self):
        # Duplicates are rebuilt once and missing entities are skipped.
        EntitySearchQueue.objects.create(entity_id=self.entities[0].pk)
        EntitySearchQueue.objects.create(entity_id=self.entities[0].pk)
        missing_id = Entity.objects.order_by("-pk").first().pk + 1
        EntitySearchQueue.objects.create(entity_id=missing_id)

        self.assertEqual(rebuild_entity_search(), 1)
        self.assertFalse(EntitySearchQueue.objects.exists())

    def test_rebuild_entity_search_queue_across_batches(self):
        # The later queued row of an entity is dropped with the first one.
        for entity in [self.entities[0], self.entities[1], self.entities[0]]:
            EntitySearchQueue.objects.create(entity_id=entity.pk)

        self.assertEqual(rebuild_entity_search(batch_size=1), 2)
        self.assertFalse(EntitySearchQueue.objects.exists())

    def test_order_by_relevance_annotation(self):
        self._create_annotation_field("organism")
        self._set_annotations(self.entities[0], {"biospecimen.organism": "zebrafish"})
        self.entities[1].name = "Zebrafish entity"
        self.entities[1].save()

        # A match in the name ranks above a match in an annotation.
        result = self._check_filter(
            {"text": "zebrafish"}, [self.entities[0], self.entities[1]]
        )
        self.assertEqual(result.data[0]["id"], self.entities[1].pk)

    def test_order_by_collection_name(self):
        """Check entities can be ordered by the collection name."""
        request = factory.get("/", {"ordering": "collection__name"}, format="json")
        force_authenticate(request, self.admin)
        response = self.viewset(request)
        received = [
            (item["collection"] or {}).get("name", None) for item in response.data
        ]
        expected = ["My collection", "Other collection", None, None]
        self.assertEqual(received, expected)

        request = factory.get("/", {"ordering": "-collection__name"}, format="json")
        force_authenticate(request, self.admin)
        response = self.viewset(request)
        received = [
            (item["collection"] or {}).get("name", None) for item in response.data
        ]
        expected.reverse()
        self.assertEqual(received, expected)

    def test_filter_by_relation(self):
        self._check_filter({"relation_id": self.relation1.id}, self.entities[:1])
        self._check_filter({"relation_id": self.relation2.id}, self.entities[1:])
        self._check_filter({"relation_id": 42}, [])

    def test_filter_group(self):
        self._check_filter({"group": self.group.pk}, [self.entities[2]])

    def test_filter_shared_with_me(self):
        self._check_filter({"shared_with_me": True}, self.entities[:3], user=self.user)
        self._check_filter(
            {"shared_with_me": False}, [self.entities[3]], user=self.user
        )


class DataViewSetFiltersTest(BaseViewSetFiltersTest):
    @classmethod
    def setUpTestData(cls):
        super().setUpTestData()
        tzone = get_current_timezone()

        descriptor_schema = DescriptorSchema.objects.create(
            slug="test-schema",
            version="1.0.0",
            contributor=cls.contributor,
            schema=[
                {
                    "name": "company",
                    "group": [
                        {
                            "name": "name",
                            "type": "basic:string:",
                            "required": False,
                        },
                        {
                            "name": "departments",
                            "type": "list:basic:string:",
                            "required": False,
                        },
                    ],
                }
            ],
        )

        cls.collection1 = Collection.objects.create(
            name="My collection",
            slug="my-collection",
            contributor=cls.contributor,
        )

        cls.collection2 = Collection.objects.create(
            name="Other collection",
            slug="other-collection",
            contributor=cls.contributor,
        )

        cls.entity1 = Entity.objects.create(
            name="My entity",
            slug="my-entity",
            collection=cls.collection1,
            contributor=cls.contributor,
        )

        cls.entity2 = Entity.objects.create(
            name="Other entity",
            slug="other-entity",
            collection=cls.collection2,
            contributor=cls.contributor,
        )

        cls.proc1 = Process.objects.create(
            type="data:test:process1:",
            name="First process",
            slug="test-process-1",
            version="1.0.0",
            contributor=cls.contributor,
            input_schema=[
                {"name": "input_data", "type": "data:test:", "required": False}
            ],
        )

        cls.proc2 = Process.objects.create(
            type="data:test:process2:",
            name="Second process",
            slug="test-process-2",
            version="1.0.0",
            contributor=cls.contributor,
            input_schema=[
                {"name": "input_data", "type": "data:test:", "required": False}
            ],
        )

        cls.data = [
            Data.objects.create(
                name="Data 0",
                slug="dataslug-0",
                contributor=cls.contributor,
                collection=cls.collection1,
                entity=cls.entity1,
                process=cls.proc1,
                status=Data.STATUS_RESOLVING,
                started=datetime.datetime(2016, 7, 31, 0, 0, tzinfo=tzone),
                finished=datetime.datetime(2016, 7, 31, 0, 30, tzinfo=tzone),
                tags=["first-tag"],
                descriptor_schema=descriptor_schema,
                descriptor={
                    "company": {
                        "name": "Genialis",
                        "departments": ["engineering", "operations"],
                    }
                },
            ),
            Data.objects.create(
                name="Data 1",
                slug="dataslug-1",
                contributor=cls.contributor,
                collection=cls.collection2,
                entity=cls.entity2,
                process=cls.proc1,
                status=Data.STATUS_DONE,
                started=datetime.datetime(2016, 7, 31, 1, 0, tzinfo=tzone),
                finished=datetime.datetime(2016, 7, 31, 1, 30, tzinfo=tzone),
                tags=["first-tag", "second-tag", "data"],
            ),
            Data.objects.create(
                name="User data",
                slug="dataslug-2",
                contributor=cls.user,
                process=cls.proc2,
                status=Data.STATUS_DONE,
                started=datetime.datetime(2016, 7, 31, 2, 0, tzinfo=tzone),
                finished=datetime.datetime(2016, 7, 31, 2, 30, tzinfo=tzone),
                tags=["second-tag"],
            ),
            Data.objects.create(
                name="Public data",
                slug="public-data",
                contributor=cls.user,
                process=cls.proc2,
                status=Data.STATUS_DONE,
                started=datetime.datetime(2016, 7, 31, 2, 0, tzinfo=tzone),
                finished=datetime.datetime(2016, 7, 31, 2, 30, tzinfo=tzone),
            ),
        ]

        cls.rel_type = RelationType.objects.create(name="series", ordered=True)
        cls.relation1 = Relation.objects.create(
            type=cls.rel_type, collection=cls.collection1, contributor=cls.contributor
        )
        cls.relation1.entities.set([cls.entity1, cls.entity2])
        cls.relation1.save()
        cls.relation2 = Relation.objects.create(
            type=cls.rel_type, collection=cls.collection2, contributor=cls.contributor
        )
        cls.relation2.entities.set([cls.entity2])
        cls.relation2.save()

        cls.data[0].created = datetime.datetime(2016, 7, 30, 0, 59, tzinfo=tzone)
        cls.data[0].save()
        cls.data[1].created = datetime.datetime(2016, 7, 30, 1, 59, tzinfo=tzone)
        cls.data[1].save()
        cls.data[2].created = datetime.datetime(2016, 7, 30, 2, 59, tzinfo=tzone)
        cls.data[2].save()

        cls.collection1.set_permission(Permission.OWNER, cls.admin)
        cls.collection1.set_permission(Permission.VIEW, cls.user)
        cls.collection2.set_permission(Permission.OWNER, cls.admin)
        cls.collection2.set_permission(Permission.VIEW, cls.user)
        cls.data[2].set_permission(Permission.OWNER, cls.user)
        cls.data[2].set_permission(Permission.VIEW, cls.group)
        cls.data[3].set_permission(Permission.VIEW, get_anonymous_user())

        cls.viewset_class = DataViewSet

    def test_filter_id(self):
        self._check_filter({"id": str(self.data[0].pk)}, [self.data[0]])
        self._check_filter({"id": 420}, [])
        self._check_filter(
            {"id__in": "{},{}".format(self.data[0].pk, self.data[2].pk)},
            [self.data[0], self.data[2]],
        )

    def test_filter_slug(self):
        self._check_filter({"slug": "dataslug-1"}, [self.data[1]])
        self._check_filter(
            {"slug__in": "dataslug-1,dataslug-2"}, [self.data[1], self.data[2]]
        )

    def test_filter_name(self):
        self._check_filter({"name": "Data 1"}, [self.data[1]])
        self._check_filter({"name": "Data"}, [])

        self._check_filter({"name__iexact": "data 1"}, [self.data[1]])

        self._check_filter({"name__startswith": "Data"}, self.data[:2])
        self._check_filter({"name__istartswith": "data"}, self.data[:2])

        self._check_filter({"name__contains": "Data"}, self.data[:2])
        self._check_filter({"name__icontains": "Data"}, self.data)

    def test_filter_tags(self):
        self._check_filter({"tags": "first-tag"}, self.data[:2])
        self._check_filter({"tags": "first-tag,second-tag"}, [self.data[1]])

    def test_filter_contributor(self):
        self._check_filter({"contributor": str(self.contributor.pk)}, self.data[:2])
        self._check_filter(
            {"contributor__in": "{},{}".format(self.contributor.pk, self.user.pk)},
            self.data,
        )

    def test_filter_owners(self):
        self._check_filter({"owners": str(self.admin.pk)}, self.data[:2])
        self._check_filter({"owners": "999999"}, [])

    def test_filter_contributor_name(self):
        # Filter by first name.
        self._check_filter({"contributor_name": "Joe"}, self.data[:2])
        # Filter by last name.
        self._check_filter({"contributor_name": "Miller"}, self.data[:2])
        # Filter by username.
        self._check_filter({"contributor_name": "contributor"}, self.data[:2])
        # Filter by combination of first and last name.
        self._check_filter({"contributor_name": "John Williams"}, self.data[2:])

    def test_filter_owners_name(self):
        # Filter by first name.
        self._check_filter({"owners_name": "James"}, self.data[:2])
        # Filter by last name.
        self._check_filter({"owners_name": "Smith"}, self.data[:2])
        # Filter by username.
        self._check_filter({"owners_name": "admin"}, self.data[:2])
        # Filter by combination of first and last name.
        self._check_filter({"owners_name": "John Williams"}, self.data[2:])

    def test_filter_permission(self):
        self._check_filter({"permission": "edit"}, self.data[2:], user=self.user)
        self._check_filter(
            {"permission": "view"},
            self.data,
            user=self.user,
        )
        self._check_filter({"permission": "owner"}, self.data[2:], user=self.user)

    def test_filter_created(self):
        self._check_filter({"created": "2016-07-30T00:59:00"}, [self.data[0]])
        self._check_filter({"created__gt": "2016-07-30T01:59:00"}, self.data[2:])
        self._check_filter({"created__gte": "2016-07-30T01:59:00"}, self.data[1:])
        self._check_filter({"created__lt": "2016-07-30T01:59:00"}, self.data[:1])
        self._check_filter({"created__lte": "2016-07-30T01:59:00"}, self.data[:2])

    def test_filter_modified(self):
        self._check_filter(
            {"modified": self.data[0].modified.isoformat()}, [self.data[0]]
        )
        self._check_filter(
            {"modified__gt": self.data[1].modified.isoformat()}, [self.data[2]]
        )
        self._check_filter(
            {"modified__gte": self.data[1].modified.isoformat()}, self.data[1:3]
        )
        self._check_filter(
            {"modified__lt": self.data[1].modified.isoformat()},
            self.data[:1] + [self.data[3]],
        )
        self._check_filter(
            {"modified__lte": self.data[1].modified.isoformat()},
            self.data[:2] + [self.data[3]],
        )

    def test_filter_started(self):
        self._check_filter({"started": "2016-07-31T00:00:00"}, [self.data[0]])
        self._check_filter({"started__gt": "2016-07-31T01:00:00"}, self.data[2:])
        self._check_filter({"started__gte": "2016-07-31T01:00:00"}, self.data[1:])
        self._check_filter({"started__lt": "2016-07-31T01:00:00"}, self.data[:1])
        self._check_filter({"started__lte": "2016-07-31T01:00:00"}, self.data[:2])

    def test_filter_finished(self):
        self._check_filter({"finished": "2016-07-31T00:30:00"}, [self.data[0]])
        self._check_filter({"finished__gt": "2016-07-31T01:30:00"}, self.data[2:])
        self._check_filter({"finished__gte": "2016-07-31T01:30:00"}, self.data[1:])
        self._check_filter({"finished__lt": "2016-07-31T01:30:00"}, self.data[:1])
        self._check_filter({"finished__lte": "2016-07-31T01:30:00"}, self.data[:2])

    def test_filter_collection(self):
        self._check_filter({"collection": str(self.collection1.pk)}, [self.data[0]])
        self._check_filter(
            {
                "collection__in": "{},{}".format(
                    self.collection1.pk, self.collection2.pk
                )
            },
            self.data[:2],
        )
        self._check_filter({"collection": "999999"}, [])
        self._check_filter(
            {"collection__in": "{},{}".format(self.collection1.pk, "999999")},
            self.data[:1],
        )
        self._check_filter(
            {"collection__isnull": True},
            self.data[2:],
        )

    def test_mixed_process_version(self):
        """Test processes with mixed versions are shown.

        When multiple data objects with different versions of the process with same
        slug are in the filter result both process versions must be returned.
        """
        # Create data object with never version of the test-process-1 process.
        process = Process.objects.create(
            slug="test-process-1", version="2.0.0", contributor=self.contributor
        )
        Data.objects.create(
            contributor=self.contributor, collection=self.collection1, process=process
        ),
        request = factory.get("/", {"collection": self.collection1.pk}, format="json")
        force_authenticate(request, self.admin)
        response = self.viewset(request)
        self.assertEqual(len(response.data), 2)
        self.assertCountEqual(
            ["1.0.0", "2.0.0"],
            [entry["process"]["version"] for entry in response.data],
        )

    def test_mixed_descriptor_schema_version(self):
        """Test processes with mixed descriptor schema versions are shown.

        When multiple data objects with different versions of the descriptor schema
        with same slug are in the filter result both process versions must be returned.
        """
        descriptor_schema = DescriptorSchema.objects.create(
            slug="test-schema",
            version="2.0.0",
            contributor=self.contributor,
            schema=[
                {
                    "name": "company",
                    "group": [
                        {
                            "name": "name",
                            "type": "basic:string:",
                            "required": False,
                        },
                        {
                            "name": "departments",
                            "type": "list:basic:string:",
                            "required": False,
                        },
                    ],
                }
            ],
        )
        Data.objects.create(
            contributor=self.contributor,
            collection=self.collection1,
            process=self.proc1,
            descriptor_schema=descriptor_schema,
        ),
        request = factory.get("/", {"collection": self.collection1.pk}, format="json")
        force_authenticate(request, self.admin)
        response = self.viewset(request)
        self.assertEqual(len(response.data), 2)
        self.assertCountEqual(
            ["1.0.0", "2.0.0"],
            [entry["descriptor_schema"]["version"] for entry in response.data],
        )

    def test_filter_collection_name(self):
        self._check_filter({"collection__name": "My collection"}, [self.data[0]])
        self._check_filter({"collection__name__icontains": "Collection"}, self.data[:2])

    def test_filter_collection_slug(self):
        self._check_filter({"collection__slug": "my-collection"}, [self.data[0]])
        self._check_filter(
            {"collection__slug__in": "my-collection,other-collection"}, self.data[:2]
        )

    def test_filter_entity(self):
        self._check_filter({"entity": str(self.entity1.pk)}, [self.data[0]])
        self._check_filter(
            {"entity__in": "{},{}".format(self.entity1.pk, self.entity2.pk)},
            self.data[:2],
        )
        self._check_filter({"entity": "999999"}, [])
        self._check_filter(
            {"entity__in": "{},{}".format(self.entity1.pk, "999999")},
            [self.data[0]],
        )
        self._check_filter(
            {"entity__in": "{},{}".format(self.entity1.pk, self.entity2.pk)},
            self.data[:2],
        )
        self._check_filter(
            {"entity__isnull": True},
            self.data[2:],
        )

    def test_filter_entity_name(self):
        self._check_filter({"entity__name": "My entity"}, [self.data[0]])
        self._check_filter({"entity__name__icontains": "Entity"}, self.data[:2])

    def test_filter_entity_slug(self):
        self._check_filter({"entity__slug": "my-entity"}, [self.data[0]])
        self._check_filter(
            {"entity__slug__in": "my-entity,other-entity"}, self.data[:2]
        )

    def test_filter_type(self):
        self._check_filter({"type": "data:"}, self.data)
        self._check_filter({"type": "data:test:"}, self.data)
        self._check_filter({"type": "data:test:process1"}, self.data[:2])
        self._check_filter({"type": "data:test:process1:"}, self.data[:2])
        self._check_filter({"type__exact": "data:test"}, [])
        self._check_filter({"type__exact": "data:test:process1:"}, self.data[:2])

    def test_filter_status(self):
        self._check_filter({"status": "OK"}, self.data[1:])
        self._check_filter({"status": "RE"}, [self.data[0]])
        self._check_filter({"status__in": "OK,RE"}, self.data)

    def test_filter_process(self):
        self._check_filter({"process": str(self.proc1.pk)}, self.data[:2])
        self._check_filter({"process": str(self.proc2.pk)}, self.data[2:])
        self._check_filter({"process": "999999"}, [])

    def test_filter_process_name(self):
        self._check_filter({"process__name": "First process"}, self.data[:2])
        self._check_filter({"process__name__iexact": "first process"}, self.data[:2])
        self._check_filter({"process__name__startswith": "First"}, self.data[:2])
        self._check_filter({"process__name": "first process"}, [])

    def test_filter_process_slug(self):
        self._check_filter({"process__slug": "test-process-1"}, self.data[:2])
        self._check_filter({"process__slug": "test-process-2"}, self.data[2:])
        self._check_filter({"process__slug": "test-process"}, [])

    def test_filter_text(self):
        # By name.
        self._check_filter({"text": "Data 1"}, [self.data[1]])
        self._check_filter({"text": "Data"}, self.data)
        self._check_filter({"text": "data"}, self.data)

        # By contributor.
        self._check_filter({"text": "joe"}, self.data[:2])
        self._check_filter({"text": "Miller"}, self.data[:2])

        # By owner.
        self._check_filter({"text": "james"}, self.data[:2])
        self._check_filter({"text": "Smith"}, self.data[:2])

        # By process name.
        self._check_filter({"text": "first"}, self.data[:2])
        self._check_filter({"text": "process"}, self.data)

        # By descriptor.
        self._check_filter({"text": "genialis"}, [self.data[0]])
        self._check_filter({"text": "engineering"}, [self.data[0]])

        # By mixed fields.
        self._check_filter({"text": "data joe"}, self.data[:2])
        self._check_filter({"text": "joe first"}, self.data[:2])

        # Check that changes are applied immediately.
        self.data[0].name = "Awesome new name"
        self.data[0].save()

        self._check_filter({"text": "awesome"}, [self.data[0]])

    def test_filter_mixed(self):
        self._check_filter(
            {"name": "Data 0", "owners_name": "James Smith"}, [self.data[0]]
        )
        self._check_filter(
            {"text": "Data 0", "owners_name": "James Smith"}, [self.data[0]]
        )

    def test_order_by_relevance(self):
        result = self._check_filter({"text": "data"}, self.data)
        self.assertEqual(result.data[0]["id"], self.data[1].pk)

        # Make another entity more important.
        data = self.data[2]
        data.name = "Data data data"
        data.save()

        result = self._check_filter({"text": "data"}, self.data)
        self.assertEqual(result.data[0]["id"], self.data[2].pk)

        # Check BAD_REQUEST status code is returned when full-text search and ordering
        # are used at the same time.
        result = self._check_filter(
            {"text": "data", "ordering": "id"},
            self.data,
            expected_status_code=status.HTTP_400_BAD_REQUEST,
        )
        self.assertContains(
            result,
            (
                "Ordering by full text search rank and other fields (id) is not "
                "supported."
            ),
            status_code=status.HTTP_400_BAD_REQUEST,
        )

    def test_ordering_entity_name(self):
        """Check that data can be ordered by the entity name."""
        expected = ["My entity", "Other entity", None, None]

        request = factory.get("/", {"ordering": "entity__name"}, format="json")
        force_authenticate(request, self.admin)
        response = self.viewset(request)
        received = [(item.get("entity") or {}).get("name") for item in response.data]
        self.assertTrue(status.is_success(response.status_code))
        self.assertEqual(expected, received)

        request = factory.get("/", {"ordering": "-entity__name"}, format="json")
        force_authenticate(request, self.admin)
        response = self.viewset(request)
        received = [(item.get("entity") or {}).get("name") for item in response.data]
        self.assertTrue(status.is_success(response.status_code))
        self.assertEqual(list(reversed(expected)), received)

    def test_nonexisting_parameter(self):
        response = self._check_filter({"foo": "bar"}, [], expected_status_code=400)

        self.assertRegex(
            str(response.data["__all__"]),
            r"Unsupported parameter\(s\): foo. Please use a combination of: .*",
        )

    def test_filter_by_relation(self):
        self._check_filter(
            {"relation_id": self.relation1.id}, [self.data[0], self.data[1]]
        )
        self._check_filter({"relation_id": self.relation2.id}, [self.data[1]])
        self._check_filter({"relation_id": 42}, [])

    def test_filter_group(self):
        self._check_filter({"group": self.group.pk}, [self.data[2]])

    def test_filter_shared_with_me(self):
        self._check_filter({"shared_with_me": True}, self.data[:3], user=self.user)
        self._check_filter({"shared_with_me": False}, [self.data[3]], user=self.user)


class DescriptorSchemaViewSetFiltersTest(BaseViewSetFiltersTest):
    def setUp(self):
        self.viewset_class = DescriptorSchemaViewSet
        super().setUp()

        tzone = get_current_timezone()

        self.ds1 = DescriptorSchema.objects.create(
            contributor=self.user, slug="slug1", name="ds1"
        )
        self.ds1.created = datetime.datetime(2015, 7, 28, 11, 57, tzinfo=tzone)
        self.ds1.save()

        self.ds2 = DescriptorSchema.objects.create(
            contributor=self.user, slug="slug2", name="ds2"
        )
        self.ds2.created = datetime.datetime(2016, 8, 29, 12, 58, 0, tzinfo=tzone)
        self.ds2.save()

        self.ds3 = DescriptorSchema.objects.create(
            contributor=self.admin, slug="slug3", name="ds3"
        )
        self.ds3.created = datetime.datetime(2017, 9, 30, 13, 59, 0, tzinfo=tzone)
        self.ds3.save()

    def test_id(self):
        self._check_filter({"id": self.ds1.pk}, [self.ds1])
        self._check_filter({"id": self.ds2.pk}, [self.ds2])
        self._check_filter({"id__in": self.ds2.pk}, [self.ds2])
        self._check_filter(
            {"id__in": "{},{}".format(self.ds1.pk, self.ds2.pk)}, [self.ds1, self.ds2]
        )
        self._check_filter({"id__gt": self.ds1.pk}, [self.ds2, self.ds3])

    def test_slug(self):
        self._check_filter({"slug": "slug1"}, [self.ds1])
        self._check_filter({"slug": "slug2"}, [self.ds2])
        self._check_filter({"slug__in": "slug"}, [])
        self._check_filter({"slug__in": "slug2,slug"}, [self.ds2])

    def test_name(self):
        self._check_filter({"name": "ds1"}, [self.ds1])
        self._check_filter({"name": "ds2"}, [self.ds2])
        self._check_filter({"name__startswith": "ds"}, [self.ds1, self.ds2, self.ds3])
        self._check_filter({"name__startswith": "ds2"}, [self.ds2])
        self._check_filter({"name__startswith": "dsx"}, [])
        self._check_filter({"name__icontains": "2"}, [self.ds2])
        self._check_filter({"name__icontains": "DS"}, [self.ds1, self.ds2, self.ds3])

    def test_contributor(self):
        self._check_filter({"contributor": self.user.pk}, [self.ds1, self.ds2])
        self._check_filter({"contributor": self.admin.pk}, [self.ds3])
        self._check_filter({"contributor": "999999"}, [])
        self._check_filter({"contributor__in": self.admin.pk}, [self.ds3])
        self._check_filter(
            {"contributor__in": "999999,{}".format(self.admin.pk)}, [self.ds3]
        )
        self._check_filter(
            {"contributor__in": "{},{}".format(self.user.pk, self.admin.pk)},
            [self.ds1, self.ds2, self.ds3],
        )

    def test_created(self):
        self._check_filter({"created": "2015-07-28T11:57:00"}, [self.ds1])
        self._check_filter({"created": "2016-08-29T12:58:00.000000"}, [self.ds2])
        self._check_filter({"created": "2017-09-30T13:59:00.000000Z"}, [self.ds3])
        self._check_filter({"created": "2017-09-30T13:59:00.000000+0000"}, [self.ds3])
        self._check_filter({"created": "2017-09-30T13:59:00.000000+0000"}, [self.ds3])

        self._check_filter({"created__date": "2016-08-29"}, [self.ds2])
        self._check_filter({"created__time": "12:58:00"}, [self.ds2])

    def test_modified(self):
        now = self.ds1.modified
        self._check_filter(
            {"modified": now.strftime("%Y-%m-%dT%H:%M:%S.%f%z")}, [self.ds1]
        )

    def test_nonexisting_parameter(self):
        response = self._check_filter(
            {"foo": "bar"}, [self.ds1], expected_status_code=400
        )

        self.assertRegex(
            str(response.data["__all__"][0]),
            r"Unsupported parameter\(s\): foo. Please use a combination of: .*",
        )


class ProcessViewSetFiltersTest(BaseViewSetFiltersTest):
    @classmethod
    def setUpTestData(cls):
        super().setUpTestData()

        cls.proc_1 = Process.objects.create(
            contributor=cls.contributor,
            type="data:alignment:bam:",
            category="analyses:alignment:",
            scheduling_class="BA",
        )

        cls.proc_2 = Process.objects.create(
            contributor=cls.contributor,
            type="data:expression:",
            category="analyses:",
            scheduling_class="IN",
        )

        cls.viewset_class = ProcessViewSet

    def test_category(self):
        self._check_filter({"category": "analyses:"}, [self.proc_1, self.proc_2])
        self._check_filter({"category": "analyses:alignment"}, [self.proc_1])

    def test_type(self):
        self._check_filter({"type": "data:"}, [self.proc_1, self.proc_2])
        self._check_filter({"type": "data:alignment:bam"}, [self.proc_1])
        self._check_filter({"type": "data:expression"}, [self.proc_2])

    def test_return_all_versions(self):
        new_version = Process.objects.create(
            contributor=self.contributor,
            type="data:expression:",
            category="analyses:",
            scheduling_class="IN",
            version="3.0.0",
        )
        self._check_filter({"type": "data:expression"}, [self.proc_2, new_version])

    def test_scheduling_class(self):
        self._check_filter({"scheduling_class": "BA"}, [self.proc_1])
        self._check_filter({"scheduling_class": "IN"}, [self.proc_2])

    def test_is_active(self):
        self._check_filter({"is_active": "true"}, [self.proc_1, self.proc_2])
        self._check_filter({"is_active": "false"}, [])

        self.proc_1.is_active = False
        self.proc_1.save()

        self._check_filter({"is_active": "true"}, [self.proc_2])
        self._check_filter({"is_active": "false"}, [self.proc_1])


class RelationViewSetFiltersTest(BaseViewSetFiltersTest):
    @classmethod
    def setUpTestData(cls):
        super().setUpTestData()

        cls.collection_1 = Collection.objects.create(
            contributor=cls.contributor,
            tags=["first-tag"],
        )

        cls.collection_2 = Collection.objects.create(
            contributor=cls.contributor,
            tags=["second-tag"],
        )

        cls.rel_type = RelationType.objects.create(name="series", ordered=True)
        cls.relation_1 = Relation.objects.create(
            type=cls.rel_type, collection=cls.collection_1, contributor=cls.contributor
        )

        cls.relation_2 = Relation.objects.create(
            type=cls.rel_type, collection=cls.collection_2, contributor=cls.contributor
        )

        cls.viewset_class = RelationViewSet

    def test_filter_tags(self):
        self._check_filter({"tags": "first-tag"}, [self.relation_1])


class EntitySearchRebuildTest(TransactionTestCase):
    """Rebuilds of entity search vectors that need committed transactions."""

    def _create_annotation_field(self):
        group = AnnotationGroup.objects.create(
            name="biospecimen", label="Biospecimen", sort_order=1
        )
        return AnnotationField.objects.create(
            name="organ",
            label="Organ",
            type=AnnotationType.STRING.value,
            sort_order=1,
            group=group,
        )

    def _search(self, text):
        query = SearchQuery(text, config="simple_unaccent")
        return set(Entity.objects.filter(search=query).values_list("pk", flat=True))

    def _create_annotated_entities(self, organs):
        """Create an entity in one collection for each organ, annotated with it."""
        self._create_annotation_field()
        collection = Collection.objects.create(contributor=self.user)
        collection.set_permission(Permission.EDIT, self.contributor)
        entities = []
        # The names must not contain the organs, since the name is searched too.
        for index, organ in enumerate(organs):
            entity = Entity.objects.create(
                name=f"Entity {index}", contributor=self.user, collection=collection
            )
            entity.update_annotations({"biospecimen.organ": organ}, self.user)
            entities.append(entity)
        rebuild_entity_search()
        return entities

    def test_duplicate_entity(self):
        pancreas, kidney = self._create_annotated_entities(["pancreas", "kidney"])

        # The duplicates of both entities get their annotation values in one
        # bulk_create.
        task = Entity.objects.filter(id__in=[pancreas.id, kidney.id]).duplicate(
            self.contributor
        )
        duplicates = dict(
            Entity.objects.filter(
                id__in=task.result(final_statuses=["OK", "ER"])
            ).values_list("name", "id")
        )
        rebuild_entity_search()

        self.assertEqual(
            self._search("pancreas"),
            {pancreas.pk, duplicates["Copy of Entity 0"]},
        )
        self.assertEqual(
            self._search("kidney"), {kidney.pk, duplicates["Copy of Entity 1"]}
        )

    def test_annotation_value_moved_between_entities(self):
        pancreas, kidney, first, second = self._create_annotated_entities(
            ["pancreas", "kidney", "liver", "lung"]
        )

        # One statement moves the values of two entities to two other entities.
        AnnotationValue.all_objects.filter(entity__in=[pancreas, kidney]).update(
            entity_id=Case(
                When(entity_id=pancreas.pk, then=Value(first.pk)),
                When(entity_id=kidney.pk, then=Value(second.pk)),
            )
        )
        rebuild_entity_search()

        self.assertEqual(self._search("pancreas"), {first.pk})
        self.assertEqual(self._search("kidney"), {second.pk})
        self.assertEqual(self._search("liver"), {first.pk})
        self.assertEqual(self._search("lung"), {second.pk})

    def test_annotation_values_deleted_across_entities(self):
        pancreas, kidney, liver = self._create_annotated_entities(
            ["pancreas", "kidney", "liver"]
        )

        # One statement deletes the values of two entities.
        AnnotationValue.all_objects.filter(entity__in=[pancreas, kidney]).delete()
        rebuild_entity_search()

        self.assertEqual(self._search("pancreas"), set())
        self.assertEqual(self._search("kidney"), set())
        self.assertEqual(self._search("liver"), {liver.pk})

    def test_migrations_reversed_and_applied_index_annotations(self):
        (pancreas,) = self._create_annotated_entities(["pancreas"])
        self.assertEqual(self._search("pancreas"), {pancreas.pk})

        try:
            call_command(
                "migrate",
                "flow",
                "0038_annotation_values_in_entity_search",
                verbosity=0,
            )
            self.assertEqual(self._search("pancreas"), set())
        finally:
            call_command("migrate", "flow", verbosity=0)
        rebuild_entity_search()

        self.assertEqual(self._search("pancreas"), {pancreas.pk})

    def test_reversed_migration_rebuilds_queued_entities(self):
        (pancreas,) = self._create_annotated_entities(["pancreas"])
        # The deletion is queued but not rebuilt, so the vector still holds the
        # value.
        AnnotationValue.all_objects.filter(entity=pancreas).delete()
        self.assertEqual(self._search("pancreas"), {pancreas.pk})

        try:
            call_command(
                "migrate",
                "flow",
                "0038_annotation_values_in_entity_search",
                verbosity=0,
            )
            self.assertEqual(self._search("pancreas"), set())
        finally:
            call_command("migrate", "flow", verbosity=0)

    def test_failed_migration_reverse_restores_annotation_search(self):
        (pancreas,) = self._create_annotated_entities(["pancreas"])
        locked = threading.Event()
        release = threading.Event()

        def lock_entity():
            try:
                with transaction.atomic(), connection.cursor() as cursor:
                    cursor.execute(
                        "SELECT id FROM flow_entity WHERE id = %s FOR NO KEY UPDATE",
                        [pancreas.pk],
                    )
                    locked.set()
                    release.wait()
            finally:
                connection.close()

        thread = threading.Thread(target=lock_entity)
        thread.start()
        try:
            self.assertTrue(locked.wait(timeout=10))
            # The rebuild of the locked entity hits the lock timeout. The failed
            # migration does not clear the flag its pre_migrate signal sets.
            with (
                self.assertRaises(DatabaseError),
                patch.object(observer_signals, "IN_MIGRATIONS", False),
            ):
                call_command(
                    "migrate",
                    "flow",
                    "0038_annotation_values_in_entity_search",
                    verbosity=0,
                )
        finally:
            release.set()
            thread.join()
        # Annotation values written afterwards are searchable again.
        pancreas.update_annotations({"biospecimen.organ": "liver"}, self.user)
        rebuild_entity_search()

        self.assertEqual(self._search("liver"), {pancreas.pk})
        self.assertEqual(self._search("pancreas"), set())

    def test_interrupted_migration_reverse_restores_annotation_search(self):
        """Restore the function when the reverse is interrupted at any step.

        A KeyboardInterrupt is not an Exception, and the DROP commits before the
        entity ids are selected and the entities rebuilt.
        """
        pancreas, kidney = self._create_annotated_entities(["pancreas", "kidney"])
        migration = importlib.import_module(
            "resolwe.flow.migrations.0039_queue_annotated_entity_search"
        )

        def restore_function():
            with connection.cursor() as cursor:
                migration.execute_sql_file(
                    cursor, "function_entity_annotation_search.sql"
                )

        # Leave the function in place for the other tests if this one fails.
        self.addCleanup(restore_function)

        class InterruptingConnection:
            """Raise KeyboardInterrupt on the given call of cursor()."""

            def __init__(self, interrupt_on):
                self.calls = 0
                self.interrupt_on = interrupt_on

            def __getattr__(self, name):
                return getattr(connection, name)

            def cursor(self):
                self.calls += 1
                if self.calls == self.interrupt_on:
                    raise KeyboardInterrupt
                return connection.cursor()

        # With one entity per batch, the cursors drop the function, select the
        # entity ids, and rebuild the first and the second entity. Interrupting
        # the fourth leaves the first entity rebuilt without its annotations.
        for interrupt_on in (1, 2, 3, 4):
            with self.subTest(interrupt_on=interrupt_on):
                EntitySearchQueue.objects.all().delete()
                schema_editor = SimpleNamespace(
                    connection=InterruptingConnection(interrupt_on)
                )
                with (
                    patch.object(migration, "BATCH_SIZE", 1),
                    self.assertRaises(KeyboardInterrupt),
                ):
                    migration.remove_annotations_from_search(None, schema_editor)

                with connection.cursor() as cursor:
                    cursor.execute(
                        "SELECT to_regprocedure("
                        "'generate_resolwe_entity_annotation_search(flow_entity)')"
                    )
                    self.assertIsNotNone(cursor.fetchone()[0])
                self.assertEqual(
                    set(EntitySearchQueue.objects.values_list("entity_id", flat=True)),
                    {pancreas.pk, kidney.pk},
                )
                rebuild_entity_search()
                self.assertEqual(self._search("pancreas"), {pancreas.pk})
                self.assertEqual(self._search("kidney"), {kidney.pk})

    def test_locked_entity_stays_queued(self):
        entity = Entity.objects.create(name="Entity", contributor=self.user)
        EntitySearchQueue.objects.create(entity_id=entity.pk)
        locked = threading.Event()
        release = threading.Event()

        def lock_entity():
            try:
                with transaction.atomic(), connection.cursor() as cursor:
                    cursor.execute(
                        "SELECT id FROM flow_entity WHERE id = %s FOR NO KEY UPDATE",
                        [entity.pk],
                    )
                    locked.set()
                    release.wait()
            finally:
                connection.close()

        thread = threading.Thread(target=lock_entity)
        thread.start()
        try:
            self.assertTrue(locked.wait(timeout=10))
            # The locked entity is skipped and queued again.
            self.assertEqual(rebuild_entity_search(), 0)
            self.assertTrue(EntitySearchQueue.objects.filter(entity_id=entity.pk))
        finally:
            release.set()
            thread.join()

        self.assertEqual(rebuild_entity_search(), 1)
        self.assertFalse(EntitySearchQueue.objects.exists())

    def test_deleted_entities_do_not_stop_rebuild(self):
        deleted = Entity.objects.create(name="Deleted", contributor=self.user)
        EntitySearchQueue.objects.create(entity_id=deleted.pk)
        deleted.delete()
        entity = Entity.objects.create(name="Entity", contributor=self.user)
        EntitySearchQueue.objects.create(entity_id=entity.pk)

        # The first batch holds only the deleted entity.
        self.assertEqual(rebuild_entity_search(batch_size=1), 1)
        self.assertFalse(EntitySearchQueue.objects.exists())


class AnnotationSearchMigrationLockTest(TestCase):
    def test_migration_locks_only_annotation_values(self):
        """Replace the search function without recreating the entity triggers.

        Recreating them would hold SHARE ROW EXCLUSIVE locks on flow_entity,
        permissions_permissionmodel and auth_user until the migration commits.
        Only flow_annotationvalue, whose triggers are created, may be locked
        against writers.
        """
        migration = importlib.import_module(
            "resolwe.flow.migrations.0038_annotation_values_in_entity_search"
        )
        with transaction.atomic():
            migration.load_triggers(None, SimpleNamespace(connection=connection))
            with connection.cursor() as cursor:
                # Every lock mode that conflicts with writers.
                cursor.execute(
                    "SELECT DISTINCT pg_class.relname FROM pg_locks "
                    "JOIN pg_class ON pg_class.oid = pg_locks.relation "
                    "WHERE pg_locks.pid = pg_backend_pid() "
                    "AND pg_class.relnamespace <> 'pg_catalog'::regnamespace "
                    "AND pg_locks.mode IN ('ShareLock', 'ShareRowExclusiveLock', "
                    "'ExclusiveLock', 'AccessExclusiveLock')"
                )
                locked = {row[0] for row in cursor.fetchall()}
        self.assertEqual(locked, {"flow_annotationvalue"})


class UserSearchTriggerMixin:
    """Objects whose search vectors hold the names of their contributor and owner.

    ``self.contributor`` contributes the collection, the entity and the data, and
    ``self.user`` owns them.
    """

    def _create_objects(self):
        process = Process.objects.create(
            name="Process", contributor=self.contributor, type="data:test:"
        )
        collection = Collection.objects.create(
            name="Collection", contributor=self.contributor
        )
        collection.set_permission(Permission.OWNER, self.user)
        entity = Entity.objects.create(
            name="Entity", contributor=self.contributor, collection=collection
        )
        data = Data.objects.create(
            name="Data",
            contributor=self.contributor,
            process=process,
            collection=collection,
            entity=entity,
            status=Data.STATUS_DONE,
        )
        return collection, entity, data

    def _row_versions(self):
        """Return the physical locations of the rows, which change on any update."""
        versions = {}
        with connection.cursor() as cursor:
            for table in ["flow_collection", "flow_entity", "flow_data"]:
                cursor.execute(f"SELECT id, ctid::text FROM {table} ORDER BY id")
                versions[table] = cursor.fetchall()
        return versions

    def _search(self, model, text):
        query = SearchQuery(text, config="simple_unaccent")
        return set(model.objects.filter(search=query).values_list("pk", flat=True))


class UserSearchTriggerTest(UserSearchTriggerMixin, TestCase):
    def setUp(self):
        super().setUp()
        self.collection, self.entity, self.data = self._create_objects()

    def test_login_does_not_update_objects(self):
        versions = self._row_versions()

        for user in [self.contributor, self.user]:
            user.last_login = datetime.datetime.now(tz=get_current_timezone())
            user.save(update_fields=["last_login"])

        self.assertEqual(self._row_versions(), versions)

    def test_name_changes_update_search(self):
        objects = {
            Collection: self.collection.pk,
            Entity: self.entity.pk,
            Data: self.data.pk,
        }
        changes = [
            (self.contributor, "username", "contributorrenamed"),
            (self.contributor, "first_name", "Contributorfirst"),
            (self.contributor, "last_name", "Contributorlast"),
            (self.user, "username", "ownerrenamed"),
            (self.user, "first_name", "Ownerfirst"),
            (self.user, "last_name", "Ownerlast"),
        ]
        for user, field, value in changes:
            with self.subTest(user=user.pk, field=field):
                setattr(user, field, value)
                user.save(update_fields=[field])
                for model, pk in objects.items():
                    self.assertEqual(self._search(model, value), {pk})

    def test_migration_locks_only_auth_user(self):
        """Recreate only the auth_user triggers.

        Reloading the whole trigger files would also hold SHARE ROW EXCLUSIVE
        locks on flow_collection, flow_entity, flow_data and
        permissions_permissionmodel until the migration commits.
        """
        migration = importlib.import_module(
            "resolwe.flow.migrations.0040_auth_user_search_triggers_on_name_change"
        )
        schema_editor = SimpleNamespace(connection=connection)
        for step in [migration.remove_trigger_condition, migration.load_triggers]:
            with self.subTest(step=step.__name__), transaction.atomic():
                step(None, schema_editor)
                with connection.cursor() as cursor:
                    # Every lock mode that conflicts with writers.
                    cursor.execute(
                        "SELECT DISTINCT pg_class.relname FROM pg_locks "
                        "JOIN pg_class ON pg_class.oid = pg_locks.relation "
                        "WHERE pg_locks.pid = pg_backend_pid() "
                        "AND pg_class.relnamespace <> 'pg_catalog'::regnamespace "
                        "AND pg_locks.mode IN ('ShareLock', "
                        "'ShareRowExclusiveLock', 'ExclusiveLock', "
                        "'AccessExclusiveLock')"
                    )
                    locked = {row[0] for row in cursor.fetchall()}
                self.assertEqual(locked, {"auth_user"})


class UserSearchTriggerMigrationTest(UserSearchTriggerMixin, TransactionTestCase):
    def _login(self):
        self.contributor.last_login = datetime.datetime.now(tz=get_current_timezone())
        self.contributor.save(update_fields=["last_login"])

    def test_migration_reverses(self):
        self._create_objects()
        try:
            call_command(
                "migrate", "flow", "0039_queue_annotated_entity_search", verbosity=0
            )
            # Without the condition a login updates the objects again.
            versions = self._row_versions()
            self._login()
            for table, rows in self._row_versions().items():
                self.assertNotEqual(rows, versions[table], table)
        finally:
            call_command("migrate", "flow", verbosity=0)

        versions = self._row_versions()
        self._login()
        self.assertEqual(self._row_versions(), versions)


class EntitySearchQueueBacklogTest(TestCase):
    def test_empty_queue_has_no_backlog(self):
        self.assertEqual(entity_search_queue_backlog(), (0, 0.0))

    def test_backlog_counts_rows_and_ages_oldest(self):
        for entity_id in (1, 2, 2):
            EntitySearchQueue.objects.create(entity_id=entity_id)
        with connection.cursor() as cursor:
            # The transaction time, which now() returns throughout the test.
            cursor.execute("SELECT now()")
            db_now = cursor.fetchone()[0]
        oldest, *others = EntitySearchQueue.objects.order_by("id")
        EntitySearchQueue.objects.filter(pk=oldest.pk).update(
            created=db_now - datetime.timedelta(seconds=90)
        )
        EntitySearchQueue.objects.filter(pk__in=[row.pk for row in others]).update(
            created=db_now - datetime.timedelta(seconds=30)
        )

        self.assertEqual(entity_search_queue_backlog(), (3, 90.0))


class EntitySearchTaskTest(SimpleTestCase):
    @patch("resolwe.flow.managers.listener.listener.logger")
    @patch("resolwe.flow.managers.listener.listener.rebuild_entity_search")
    def test_rebuilds_periodically_after_errors(self, rebuild, logger):
        # The cancellation stops the loop after the third rebuild.
        rebuild.side_effect = [RuntimeError("error"), 1, asyncio.CancelledError()]

        with self.assertRaises(asyncio.CancelledError):
            async_to_sync(ListenerProtocol.entity_search_task)(None, interval=0)

        self.assertEqual(rebuild.call_count, 3)
        self.assertEqual(
            logger.exception.call_args_list,
            [call("Error rebuilding the entity search vectors.")],
        )

    @patch("resolwe.flow.managers.listener.listener.logger")
    @patch("resolwe.flow.managers.listener.listener.metrics_reporter")
    @patch("resolwe.flow.managers.listener.listener.entity_search_queue_backlog")
    def test_reports_queue_backlog_periodically_after_errors(
        self, backlog, reporter, logger
    ):
        # The cancellation stops the loop after the third read.
        backlog.side_effect = [
            RuntimeError("error"),
            (3, 90.0),
            asyncio.CancelledError(),
        ]

        with self.assertRaises(asyncio.CancelledError):
            async_to_sync(ListenerProtocol.entity_search_queue_metrics_task)(
                None, interval=0
            )

        self.assertEqual(backlog.call_count, 3)
        self.assertEqual(
            reporter.report_entity_search_queue.call_args_list, [call(3, 90.0)]
        )
        self.assertEqual(
            logger.exception.call_args_list,
            [call("Error reading the entity search queue backlog.")],
        )


class EntitySearchQueueMetricsStartupTest(SimpleTestCase):
    def _enter_and_exit_listener(self, metrics_enabled: bool):
        """Enter and exit a listener and return its protocol and metrics task state.

        The protocol tasks run until they are cancelled. The state is whether the
        metrics task is cancelled once the listener exits, or None when the task
        was not started. It is read before :func:`asyncio.run` cancels the tasks
        that are left.
        """

        async def run_until_cancelled(*args):
            await asyncio.Event().wait()

        protocol = MagicMock(
            heartbeat_task=AsyncMock(side_effect=run_until_cancelled),
            entity_search_queue_metrics_task=AsyncMock(side_effect=run_until_cancelled),
        )
        # Patch only this instance. The test runner keeps the module listener
        # running in another thread of this process, and a patch on the class
        # would replace its protocol and methods too.
        listener = ExecutorListener()
        listener._listener_protocol = protocol

        async def enter_and_exit():
            async with listener:
                # Let the started tasks run up to their first await.
                await asyncio.sleep(0)
            metrics_task = listener._entity_search_metrics_future
            if metrics_task is None:
                return None
            # Let the cancellation reach the task.
            await asyncio.sleep(0)
            return metrics_task.cancelled()

        with (
            patch.object(listener, "run", AsyncMock()),
            patch.object(listener, "channels_listener", AsyncMock()),
            patch(
                "resolwe.flow.managers.listener.listener.metrics_reporter"
            ) as reporter,
        ):
            reporter.enabled = metrics_enabled
            metrics_cancelled = asyncio.run(enter_and_exit())
        return protocol, metrics_cancelled

    def test_listener_reports_backlog_when_metrics_enabled(self):
        protocol, metrics_cancelled = self._enter_and_exit_listener(
            metrics_enabled=True
        )

        protocol.entity_search_queue_metrics_task.assert_awaited_once_with(30.0)
        self.assertIs(metrics_cancelled, True)

    def test_listener_does_not_report_backlog_when_metrics_disabled(self):
        protocol, metrics_cancelled = self._enter_and_exit_listener(
            metrics_enabled=False
        )

        protocol.entity_search_queue_metrics_task.assert_not_called()
        self.assertIsNone(metrics_cancelled)
