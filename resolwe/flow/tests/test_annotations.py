# pylint: disable=missing-docstring
import re
import threading
import time
from datetime import datetime
from typing import Any, Sequence

from django.core.exceptions import ValidationError
from django.db import connection, transaction
from django.db.models import ProtectedError
from django.test.utils import CaptureQueriesContext
from django.urls import reverse
from django.utils.timezone import now
from rest_framework import status
from rest_framework.response import Response
from rest_framework.test import APIClient, APIRequestFactory, force_authenticate

from resolwe.flow.models import (
    AnnotationField,
    Collection,
    Entity,
    EntitySearchQueue,
)
from resolwe.flow.models.annotations import (
    AnnotationGroup,
    AnnotationPreset,
    AnnotationType,
    AnnotationValue,
)
from resolwe.flow.models.utils import bulk_duplicate_entity
from resolwe.flow.serializers.annotations import (
    AnnotationFieldSerializer,
    AnnotationValueSerializer,
)
from resolwe.flow.views import (
    AnnotationFieldViewSet,
    AnnotationPresetViewSet,
    AnnotationValueViewSet,
    EntityViewSet,
)
from resolwe.permissions.models import Permission, get_anonymous_user
from resolwe.test import TestCase, TransactionTestCase

factory = APIRequestFactory()


class AnnotationValueTest(TestCase):
    """Test annotation value model."""

    def setUp(self):
        """Prepare the test entity and annotation values."""
        super().setUp()
        self.entity: Entity = Entity.objects.create(
            name="Entity", contributor=self.contributor
        )
        annotation_group: AnnotationGroup = AnnotationGroup.objects.create(
            name="group", label="Annotation group", sort_order=1
        )
        self.field = AnnotationField.objects.create(
            name="field_1",
            label="Field 1 label",
            type=AnnotationType.STRING.value,
            sort_order=1,
            group=annotation_group,
        )
        self.value = AnnotationValue.objects.create(
            entity=self.entity,
            field=self.field,
            value="Test",
            contributor=self.contributor,
        )

    def test_get_annotation(self):
        self.assertEqual(self.entity.get_annotation("group.field_1"), "Test")
        # Create delete marker and test again.
        self.value.deleted = True
        self.value.save()
        self.assertIsNone(self.entity.get_annotation("group.field_1"))
        self.assertEqual(
            self.entity.get_annotation("group.field_1", "default"), "default"
        )

    def test_protected(self):
        """Assert field can not be removed while values exist."""
        with self.assertRaises(ProtectedError):
            self.field.delete()
        self.value.delete()
        self.field.delete()

    def _deleted_field(self) -> AnnotationField:
        """Return a field instance whose row is deleted."""
        field = AnnotationField.objects.create(
            name="deleted",
            label="Deleted",
            type=AnnotationType.STRING.value,
            sort_order=2,
            group=self.field.group,
        )
        field_id = field.pk
        field.delete()
        field.pk = field_id
        return field

    def test_save_with_deleted_field_is_rejected(self):
        field = self._deleted_field()
        value = AnnotationValue(
            entity=self.entity, field=field, value="x", contributor=self.contributor
        )
        with self.assertRaisesMessage(
            ValidationError, f"Annotation fields [{field.pk}] do not exist."
        ):
            value.save()
        self.assertFalse(AnnotationValue.all_objects.filter(field_id=field.pk).exists())

    def test_add_annotations_with_deleted_field_is_rejected(self):
        field = self._deleted_field()
        with self.assertRaisesMessage(
            ValidationError, f"Annotation fields [{field.pk}] do not exist."
        ):
            AnnotationValue.objects.add_annotations(
                [
                    {
                        "field": field,
                        "entity": self.entity,
                        "value": "x",
                        "contributor": self.contributor,
                    }
                ]
            )
        self.assertFalse(AnnotationValue.all_objects.filter(field_id=field.pk).exists())


class AddAnnotationsTest(TestCase):
    """Test writing annotation values of several entities at once."""

    def setUp(self):
        super().setUp()
        self.collection = Collection.objects.create(
            name="Collection", contributor=self.contributor
        )
        self.collection.set_permission(Permission.EDIT, self.contributor)
        self.entities = [
            Entity.objects.create(
                name=f"Entity {index}",
                contributor=self.contributor,
                collection=self.collection,
            )
            for index in range(4)
        ]
        group = AnnotationGroup.objects.create(
            name="biospecimen", label="Biospecimen", sort_order=1
        )
        self.organ = AnnotationField.objects.create(
            name="organ",
            label="Organ",
            type=AnnotationType.STRING.value,
            sort_order=1,
            group=group,
        )
        self.age = AnnotationField.objects.create(
            name="age",
            label="Age",
            type=AnnotationType.INTEGER.value,
            sort_order=2,
            group=group,
        )
        initial = [
            (0, self.organ, "pancreas"),
            (0, self.age, 50),
            (1, self.organ, "kidney"),
            (1, self.age, 60),
            (2, self.organ, "liver"),
            (3, self.organ, "skin"),
        ]
        self.initial_ids = {}
        for index, field, value in initial:
            annotation_value = AnnotationValue.objects.create(
                entity=self.entities[index],
                field=field,
                value=value,
                contributor=self.contributor,
            )
            self.initial_ids[(index, field.name)] = annotation_value.pk
        EntitySearchQueue.objects.all().delete()

    def _live_values(self) -> dict[tuple[int, str], Any]:
        """Return the live values by entity index and field name."""
        index = {entity.pk: i for i, entity in enumerate(self.entities)}
        return {
            (index[value.entity_id], value.field.name): value.value
            for value in AnnotationValue.objects.filter(entity__in=self.entities)
        }

    def _queued_entities(self) -> set[int]:
        """Return the indices of the entities queued for a search rebuild."""
        index = {entity.pk: i for i, entity in enumerate(self.entities)}
        return {
            index[entity_id]
            for entity_id in EntitySearchQueue.objects.values_list(
                "entity_id", flat=True
            )
        }

    def test_list_post_replaces_and_deletes_values_of_several_entities(self):
        client = APIClient()
        client.force_authenticate(self.contributor)
        # The entities are not listed in the order of their ids.
        payload = [
            (1, self.organ, "lung"),  # replaced
            (0, self.organ, None),  # deleted
            (1, self.age, 60),  # unchanged
            (3, self.organ, "skin"),  # unchanged
            (0, self.age, 51),  # replaced
            (2, self.age, 70),  # new
        ]
        response = client.post(
            reverse("resolwe-api:annotationvalue-list"),
            [
                {"entity": self.entities[index].pk, "field": field.pk, "value": value}
                for index, field, value in payload
            ],
            format="json",
        )

        self.assertEqual(response.status_code, status.HTTP_201_CREATED)
        # The response holds the created values in the order of the request.
        self.assertEqual(
            [(item["entity"], item["field"], item["value"]) for item in response.data],
            [
                (self.entities[1].pk, self.organ.pk, "lung"),
                (self.entities[0].pk, self.age.pk, 51),
                (self.entities[2].pk, self.age.pk, 70),
            ],
        )
        self.assertEqual(
            self._live_values(),
            {
                (0, "age"): 51,
                (1, "organ"): "lung",
                (1, "age"): 60,
                (2, "organ"): "liver",
                (2, "age"): 70,
                (3, "organ"): "skin",
            },
        )
        # Replaced and deleted values stay in the history, unchanged values are
        # not written again.
        replaced = [(0, "organ"), (0, "age"), (1, "organ")]
        self.assertCountEqual(
            AnnotationValue.all_objects.filter(deleted=True).values_list(
                "pk", flat=True
            ),
            [self.initial_ids[key] for key in replaced],
        )
        for key in [(1, "age"), (2, "organ"), (3, "organ")]:
            self.assertFalse(
                AnnotationValue.all_objects.get(pk=self.initial_ids[key]).deleted
            )
        # Every entity with a changed value is queued, the unchanged one is not.
        self.assertEqual(self._queued_entities(), {0, 1, 2})

    def test_add_annotations_writes_each_batch_set_based(self):
        annotations = [
            (2, self.organ, "brain"),
            (0, self.organ, "lung"),
            (1, self.organ, None),
            (0, self.age, 51),
        ]
        with CaptureQueriesContext(connection) as context:
            created = AnnotationValue.objects.add_annotations(
                [
                    {
                        "entity": self.entities[index],
                        "field": field,
                        "contributor": self.contributor,
                        "value": value,
                    }
                    for index, field, value in annotations
                ]
            )

        self.assertEqual(
            [(value.entity, value.field, value.value) for value in created],
            [
                (self.entities[2], self.organ, "brain"),
                (self.entities[0], self.organ, "lung"),
                (self.entities[0], self.age, 51),
            ],
        )
        self.assertTrue(all(value.pk for value in created))
        statements = [query["sql"] for query in context.captured_queries]
        # One UPDATE marks the replaced and deleted values, one INSERT creates.
        writes = [
            sql
            for sql in statements
            if sql.startswith(
                ('INSERT INTO "flow_annotationvalue"', 'UPDATE "flow_annotationvalue"')
            )
        ]
        self.assertEqual(len(writes), 2, writes)
        # The live values are locked in the order of entity and field ids.
        locking = [sql for sql in statements if "FOR NO KEY UPDATE" in sql]
        self.assertEqual(len(locking), 1, statements)
        self.assertIn(
            'ORDER BY "flow_annotationvalue"."entity_id" ASC, '
            '"flow_annotationvalue"."field_id" ASC',
            locking[0],
        )
        self.assertEqual(self._queued_entities(), {0, 1, 2})

    def test_invalid_value_writes_nothing(self):
        client = APIClient()
        client.force_authenticate(self.contributor)
        response = client.post(
            reverse("resolwe-api:annotationvalue-list"),
            [
                {
                    "entity": self.entities[0].pk,
                    "field": self.organ.pk,
                    "value": "lung",
                },
                {"entity": self.entities[1].pk, "field": self.age.pk, "value": "old"},
            ],
            format="json",
        )

        self.assertEqual(response.status_code, status.HTTP_400_BAD_REQUEST)
        self.assertEqual(
            response.data["error"],
            ["The value 'old' is not of the expected type 'int'."],
        )
        self.assertEqual(self._live_values()[(0, "organ")], "pancreas")
        self.assertEqual(self._live_values()[(1, "age")], 60)
        self.assertFalse(AnnotationValue.all_objects.filter(deleted=True).exists())
        self.assertFalse(EntitySearchQueue.objects.exists())

    def test_update_annotations_without_update_deletes_only_values_not_given(self):
        self.entities[0].update_annotations(
            {"biospecimen.age": 50}, self.contributor, update=False
        )

        live_values = self._live_values()
        self.assertNotIn((0, "organ"), live_values)
        self.assertEqual(live_values[(0, "age")], 50)
        # The unchanged value is kept, not rewritten.
        self.assertEqual(
            AnnotationValue.objects.get(entity=self.entities[0], field=self.age).pk,
            self.initial_ids[(0, "age")],
        )
        self.assertEqual(
            {key: value for key, value in live_values.items() if key[0] != 0},
            {
                (1, "organ"): "kidney",
                (1, "age"): 60,
                (2, "organ"): "liver",
                (3, "organ"): "skin",
            },
        )
        self.assertEqual(self._queued_entities(), {0})

    def test_update_annotations_without_update_deletes_values_of_older_field_versions(
        self,
    ):
        organ_v1 = AnnotationField.objects.create(
            name="organ",
            label="Organ",
            type=AnnotationType.STRING.value,
            sort_order=1,
            group=self.organ.group,
            version="1.0.0",
        )
        AnnotationValue.objects.create(
            entity=self.entities[0],
            field=organ_v1,
            value="lung",
            contributor=self.contributor,
        )

        self.entities[0].update_annotations(
            {"biospecimen.age": 50}, self.contributor, update=False
        )

        self.assertEqual(
            list(
                AnnotationValue.objects.filter(entity=self.entities[0]).values_list(
                    "pk", flat=True
                )
            ),
            [self.initial_ids[(0, "age")]],
        )

    def test_new_values_with_colliding_slugs_get_distinct_slugs(self):
        # The entity slug is so long that the field group and field names are cut
        # off the slugs of its annotation values.
        entity = Entity.objects.create(
            name="x" * 120, contributor=self.contributor, collection=self.collection
        )

        entity.update_annotations(
            {"biospecimen.organ": "lung", "biospecimen.age": 40}, self.contributor
        )

        slugs = list(
            AnnotationValue.objects.filter(entity=entity).values_list("slug", flat=True)
        )
        self.assertEqual(len(slugs), 2)
        self.assertEqual(len(set(slugs)), 2)


class AddAnnotationsConcurrencyTest(TransactionTestCase):
    """Test concurrent writes of the same annotation value."""

    def setUp(self):
        super().setUp()
        self.entity = Entity.objects.create(name="Entity", contributor=self.contributor)
        group = AnnotationGroup.objects.create(
            name="biospecimen", label="Biospecimen", sort_order=1
        )
        self.organ = AnnotationField.objects.create(
            name="organ",
            label="Organ",
            type=AnnotationType.STRING.value,
            sort_order=1,
            group=group,
        )
        AnnotationValue.objects.create(
            entity=self.entity,
            field=self.organ,
            value="liver",
            contributor=self.contributor,
        )

    def _wait_for_lock_wait(self, pid: int):
        """Wait until the connection with the given backend pid waits for a lock."""
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            with connection.cursor() as cursor:
                cursor.execute(
                    "SELECT wait_event_type FROM pg_stat_activity WHERE pid = %s",
                    [pid],
                )
                if cursor.fetchone()[0] == "Lock":
                    return
            time.sleep(0.05)
        self.fail("The connection does not wait for a lock.")

    def test_delete_waiting_for_concurrent_replace_deletes_new_value(self):
        replaced = threading.Event()
        release = threading.Event()
        delete_started = threading.Event()
        delete_pid = []
        errors = []

        def write(value):
            try:
                with transaction.atomic():
                    if value is None:
                        with connection.cursor() as cursor:
                            cursor.execute("SELECT pg_backend_pid()")
                            delete_pid.append(cursor.fetchone()[0])
                        delete_started.set()
                    AnnotationValue.objects.add_annotations(
                        [
                            {
                                "entity": self.entity,
                                "field": self.organ,
                                "contributor": self.contributor,
                                "value": value,
                            }
                        ]
                    )
                    if value is not None:
                        replaced.set()
                        release.wait(timeout=10)
            except Exception as error:
                errors.append(error)
            finally:
                connection.close()

        replace = threading.Thread(target=write, args=("lung",))
        delete = threading.Thread(target=write, args=(None,))
        replace.start()
        try:
            self.assertTrue(replaced.wait(timeout=10))
            delete.start()
            self.assertTrue(delete_started.wait(timeout=10))
            # The delete waits for the lock on the value that the replace holds.
            self._wait_for_lock_wait(delete_pid[0])
        finally:
            release.set()
            replace.join()
            if delete.ident is not None:
                delete.join()

        self.assertEqual(errors, [])
        # The delete committed last, so no value is live.
        self.assertFalse(
            AnnotationValue.objects.filter(
                entity=self.entity, field=self.organ
            ).exists()
        )


class AnnotationFieldRelabelTest(TestCase):
    """Test relabelling annotation values when the field vocabulary changes."""

    def setUp(self):
        """Prepare a vocabulary field with values on several entities."""
        super().setUp()
        self.group = AnnotationGroup.objects.create(
            name="group", label="Annotation group", sort_order=1
        )
        self.field = self._create_field("field", {"a": "A", "b": "B", "c": "C"})
        self.entities = [
            Entity.objects.create(name=f"E{index}", contributor=self.contributor)
            for index in range(4)
        ]
        self.values = [
            self._create_value(entity, self.field, value)
            for entity, value in zip(self.entities, ["a", "b", "c", "a"])
        ]
        # The value of the last entity is deleted.
        AnnotationValue.all_objects.filter(pk=self.values[3].pk).update(deleted=True)
        EntitySearchQueue.objects.all().delete()

    def _create_field(self, name: str, vocabulary: Any) -> AnnotationField:
        return AnnotationField.objects.create(
            name=name,
            label=name,
            type=AnnotationType.STRING.value,
            sort_order=1,
            group=self.group,
            vocabulary=vocabulary,
        )

    def _create_value(
        self, entity: Entity, field: AnnotationField, value: Any
    ) -> AnnotationValue:
        return AnnotationValue.objects.create(
            entity=entity, field=field, value=value, contributor=self.contributor
        )

    def _labels(self) -> list[Any]:
        return [
            AnnotationValue.all_objects.get(pk=value.pk).label for value in self.values
        ]

    def _queued_entity_ids(self) -> set[int]:
        return set(EntitySearchQueue.objects.values_list("entity_id", flat=True))

    def _relabel_statements(self, field: AnnotationField) -> list[str]:
        """Relabel the field and return its updates of values, digits masked."""
        field.vocabulary = {"a": "A2"}
        with CaptureQueriesContext(connection) as context:
            field.save()
        return [
            re.sub(r"\d+", "N", query["sql"])
            for query in context.captured_queries
            if re.search(r'\bUPDATE\s+"?flow_annotationvalue\b', query["sql"], re.I)
        ]

    def test_relabel_statements_independent_of_value_count(self):
        """The relabel must not build an expression over every value."""
        small_field = self._create_field("small", {"a": "A"})
        large_field = self._create_field("large", {"a": "A"})
        self._create_value(self.entities[0], small_field, "a")
        for entity in self.entities[:3]:
            self._create_value(entity, large_field, "a")
        for index in range(7):
            entity = Entity.objects.create(
                name=f"Large {index}", contributor=self.contributor
            )
            self._create_value(entity, large_field, "a")

        small_statements = self._relabel_statements(small_field)
        large_statements = self._relabel_statements(large_field)

        self.assertEqual(len(small_statements), 1)
        self.assertEqual(large_statements, small_statements)
        self.assertEqual(
            set(
                AnnotationValue.objects.filter(field=large_field).values_list(
                    "_value__label", flat=True
                )
            ),
            {"A2"},
        )

    def test_relabel_several_terms(self):
        """Changed terms are relabelled and only their entities are queued."""
        self.field.vocabulary = {"a": "A2", "b": "B2", "c": "C", "d": "D"}
        self.field.save()

        # The label of the deleted value is kept.
        self.assertEqual(self._labels(), ["A2", "B2", "C", "A"])
        self.assertEqual(
            self._queued_entity_ids(), {self.entities[0].pk, self.entities[1].pk}
        )

    def test_relabel_vocabulary_removed(self):
        """Without a vocabulary the labels are the values."""
        self.field.vocabulary = None
        self.field.save()

        self.assertEqual(self._labels(), ["a", "b", "c", "A"])
        self.assertEqual(
            self._queued_entity_ids(), {entity.pk for entity in self.entities[:3]}
        )

    def test_relabel_term_removed_from_vocabulary(self):
        """A vocabulary without a used term is rejected and labels are kept."""
        self.field.vocabulary = {"a": "A2", "b": "B2"}
        with self.assertRaisesMessage(
            ValidationError,
            str(["The value 'c' is not valid for the field group.field."]),
        ):
            self.field.save()

        self.assertEqual(self._labels(), ["A", "B", "C", "A"])
        self.assertEqual(self._queued_entity_ids(), set())

    def test_relabel_vocabulary_not_mapping(self):
        """A vocabulary that does not map values to labels is rejected."""
        self.field.vocabulary = ["a", "b", "c"]
        with self.assertRaisesMessage(
            ValidationError, "The vocabulary of the field group.field must map"
        ):
            self.field.save()

        self.assertEqual(
            [
                AnnotationValue.all_objects.get(pk=value.pk)._value
                for value in self.values
            ],
            [
                {"value": "a", "label": "A"},
                {"value": "b", "label": "B"},
                {"value": "c", "label": "C"},
                {"value": "a", "label": "A"},
            ],
        )
        self.assertEqual(self._queued_entity_ids(), set())

    def test_new_field_vocabulary_not_mapping(self):
        """A new field with a vocabulary that is not a mapping is rejected."""
        with self.assertRaisesMessage(
            ValidationError, "The vocabulary of the field group.listed must map"
        ):
            self._create_field("listed", ["a", "b"])

        self.assertFalse(AnnotationField.objects.filter(name="listed").exists())

    def test_rejected_vocabulary_not_saved(self):
        """A field change that its values reject is not saved."""
        self.field.label = "New label"
        self.field.vocabulary = {"a": "A2", "b": "B2"}
        with self.assertRaises(ValidationError):
            self.field.save()

        self.field.refresh_from_db()
        self.assertEqual(self.field.label, "field")
        self.assertEqual(self.field.vocabulary, {"a": "A", "b": "B", "c": "C"})

    def test_rejected_type_not_saved(self):
        """A type that the values reject is not saved with the new vocabulary."""
        self.field.vocabulary = {"a": "A2", "b": "B2", "c": "C2"}
        self.field.type = AnnotationType.INTEGER.value
        with self.assertRaises(ValidationError):
            self.field.save()

        self.assertEqual(self._labels(), ["A", "B", "C", "A"])
        self.field.refresh_from_db()
        self.assertEqual(self.field.type, AnnotationType.STRING.value)
        self.assertEqual(self.field.vocabulary, {"a": "A", "b": "B", "c": "C"})

    def test_vocabulary_not_in_update_fields(self):
        """A vocabulary left out of update_fields is neither saved nor applied."""
        self.field.label = "New label"
        self.field.vocabulary = {"a": "A2", "b": "B2", "c": "C2"}
        self.field.save(update_fields=["label"])

        self.assertEqual(self._labels(), ["A", "B", "C", "A"])
        stored = AnnotationField.objects.get(pk=self.field.pk)
        self.assertEqual(stored.label, "New label")
        self.assertEqual(stored.vocabulary, {"a": "A", "b": "B", "c": "C"})

        # Saving the vocabulary later relabels the values.
        self.field.save(update_fields=["vocabulary"])
        self.assertEqual(self._labels(), ["A2", "B2", "C2", "A"])

    def test_vocabulary_in_update_fields_iterator(self):
        """A vocabulary saved through a one-shot update_fields relabels the values."""
        self.field.vocabulary = {"a": "A2", "b": "B2", "c": "C2"}
        self.field.save(update_fields=iter(["vocabulary"]))

        self.assertEqual(self._labels(), ["A2", "B2", "C2", "A"])

    def test_type_not_in_update_fields(self):
        """A type left out of update_fields does not revalidate the values."""
        self.field.label = "New label"
        self.field.type = AnnotationType.INTEGER.value
        self.field.save(update_fields=["label"])

        stored = AnnotationField.objects.get(pk=self.field.pk)
        self.assertEqual(stored.label, "New label")
        self.assertEqual(stored.type, AnnotationType.STRING.value)

        # Saving the type later revalidates the values.
        with self.assertRaises(ValidationError):
            self.field.save(update_fields=["type"])

    def test_vocabulary_and_type_change_validates_values_once(self):
        """A save that changes the vocabulary and the type reads the values once."""
        field = self._create_field("dates", {"2020-01-01": "Jan"})
        value = self._create_value(self.entities[0], field, "2020-01-01")
        field.vocabulary = {"2020-01-01": "January"}
        field.type = AnnotationType.DATE.value
        with CaptureQueriesContext(connection) as context:
            field.save()

        # The values are read through a server-side cursor (DECLARE ... SELECT).
        value_reads = [
            query["sql"]
            for query in context.captured_queries
            if 'FROM "flow_annotationvalue"' in query["sql"]
        ]
        self.assertEqual(len(value_reads), 1)
        self.assertEqual(AnnotationValue.objects.get(pk=value.pk).label, "January")

    def test_relabel_non_string_value_is_its_own_label(self):
        """Without a vocabulary a number is its own label and stays a number."""
        field = AnnotationField.objects.create(
            name="number",
            label="number",
            type=AnnotationType.INTEGER.value,
            sort_order=1,
            group=self.group,
        )
        value = self._create_value(self.entities[0], field, 5)
        # A label written under a vocabulary the field had before, without
        # validation.
        AnnotationField._base_manager.filter(pk=field.pk).update(
            vocabulary={"5": "five"}
        )
        AnnotationValue.all_objects.filter(pk=value.pk).update(
            _value={"value": 5, "label": "five"}
        )
        field = AnnotationField.objects.get(pk=field.pk)
        field.vocabulary = None
        field.save()

        self.assertEqual(
            AnnotationValue.all_objects.get(pk=value.pk)._value,
            {"value": 5, "label": 5},
        )

    def test_relabel_term_of_deleted_value_removed(self):
        """A term used only by deleted values can be removed."""
        AnnotationValue.all_objects.filter(pk=self.values[0].pk).update(deleted=True)
        EntitySearchQueue.objects.all().delete()
        self.field.vocabulary = {"b": "B2", "c": "C"}
        self.field.save()

        self.assertEqual(self._labels(), ["A", "B2", "C", "A"])
        self.assertEqual(self._queued_entity_ids(), {self.entities[1].pk})

    def test_vocabulary_reverted_after_refresh_relabels_values(self):
        """A vocabulary reverted after a refresh relabels the values back."""
        original_vocabulary = {"a": "A", "b": "B", "c": "C"}
        other = AnnotationField.objects.get(pk=self.field.pk)
        other.vocabulary = {"a": "A2", "b": "B2", "c": "C2"}
        other.save()
        self.assertEqual(self._labels(), ["A2", "B2", "C2", "A"])

        self.field.refresh_from_db()
        self.field.vocabulary = original_vocabulary
        self.field.save()

        self.assertEqual(self._labels(), ["A", "B", "C", "A"])
        self.assertEqual(
            AnnotationField.objects.get(pk=self.field.pk).vocabulary,
            original_vocabulary,
        )

    def test_type_reverted_after_refresh_revalidates_values(self):
        """A type reverted after a refresh is rejected by values it does not allow."""
        field = AnnotationField.objects.create(
            name="number",
            label="number",
            type=AnnotationType.INTEGER.value,
            sort_order=1,
            group=self.group,
        )
        self._create_value(self.entities[0], field, 5)
        other = AnnotationField.objects.get(pk=field.pk)
        other.type = AnnotationType.DECIMAL.value
        other.save()
        self._create_value(self.entities[1], other, 1.5)

        field.refresh_from_db()
        field.type = AnnotationType.INTEGER.value
        with self.assertRaisesMessage(
            ValidationError, "The value '1.5' is not of the expected type 'int'."
        ):
            field.save()

        self.assertEqual(
            AnnotationField.objects.get(pk=field.pk).type,
            AnnotationType.DECIMAL.value,
        )

    def test_unchanged_save_after_refresh_does_not_touch_values(self):
        """A save after a refresh without changes neither reads nor writes values."""
        other = AnnotationField.objects.get(pk=self.field.pk)
        other.vocabulary = {"a": "A2", "b": "B2", "c": "C2"}
        other.save()

        self.field.refresh_from_db()
        with CaptureQueriesContext(connection) as context:
            self.field.save()

        self.assertEqual(
            [
                query["sql"]
                for query in context.captured_queries
                if "flow_annotationvalue" in query["sql"]
            ],
            [],
        )

    def test_unchanged_save_after_type_refresh_does_not_read_values(self):
        """A save after a refresh of a changed type does not read the values."""
        field = AnnotationField.objects.create(
            name="number",
            label="number",
            type=AnnotationType.INTEGER.value,
            sort_order=1,
            group=self.group,
        )
        self._create_value(self.entities[0], field, 5)
        other = AnnotationField.objects.get(pk=field.pk)
        other.type = AnnotationType.DECIMAL.value
        other.save()

        field.refresh_from_db()
        with CaptureQueriesContext(connection) as context:
            field.save()

        self.assertEqual(
            [
                query["sql"]
                for query in context.captured_queries
                if "flow_annotationvalue" in query["sql"]
            ],
            [],
        )

    def test_refresh_of_other_fields_keeps_vocabulary_change(self):
        """A refresh that does not reload the vocabulary keeps its change."""
        self.field.vocabulary = {"a": "A2", "b": "B2", "c": "C2"}
        self.field.refresh_from_db(fields=["name"])
        self.field.save()

        self.assertEqual(self._labels(), ["A2", "B2", "C2", "A"])

    def test_refresh_of_other_fields_keeps_type_change(self):
        """A refresh that does not reload the type keeps its change."""
        self.field.type = AnnotationType.INTEGER.value
        self.field.refresh_from_db(fields=iter(["name"]))
        with self.assertRaises(ValidationError):
            self.field.save()

    def test_deferred_vocabulary_assigned_relabels_values(self):
        """A vocabulary assigned without loading it relabels the values."""
        field = AnnotationField.objects.defer("vocabulary").get(pk=self.field.pk)
        field.vocabulary = {"a": "A2", "b": "B2", "c": "C2"}
        field.save()

        self.assertEqual(self._labels(), ["A2", "B2", "C2", "A"])

    def test_stale_vocabulary_saved_relabels_values(self):
        """A save of a vocabulary that another save changed relabels the values."""
        original_vocabulary = {"a": "A", "b": "B", "c": "C"}
        other = AnnotationField.objects.get(pk=self.field.pk)
        other.vocabulary = {"a": "A2", "b": "B2", "c": "C2"}
        other.save()
        self.assertEqual(self._labels(), ["A2", "B2", "C2", "A"])

        # The field still holds the vocabulary it was loaded with.
        self.field.vocabulary = original_vocabulary
        self.field.save()

        self.assertEqual(self._labels(), ["A", "B", "C", "A"])
        self.assertEqual(
            AnnotationField.objects.get(pk=self.field.pk).vocabulary,
            original_vocabulary,
        )

    def test_stale_type_saved_revalidates_values(self):
        """A save of a type that another save changed revalidates the values."""
        field = AnnotationField.objects.create(
            name="number",
            label="number",
            type=AnnotationType.INTEGER.value,
            sort_order=1,
            group=self.group,
        )
        self._create_value(self.entities[0], field, 5)
        other = AnnotationField.objects.get(pk=field.pk)
        other.type = AnnotationType.DECIMAL.value
        other.save()
        self._create_value(self.entities[1], other, 1.5)

        # The field still holds the type it was loaded with.
        with self.assertRaisesMessage(
            ValidationError, "The value '1.5' is not of the expected type 'int'."
        ):
            field.save()

        self.assertEqual(
            AnnotationField.objects.get(pk=field.pk).type,
            AnnotationType.DECIMAL.value,
        )

    def test_deferred_vocabulary_not_assigned_is_not_loaded(self):
        """A save of a field loaded without its vocabulary keeps it and the labels."""
        field = AnnotationField.objects.defer("vocabulary").get(pk=self.field.pk)
        field.label = "New label"
        with CaptureQueriesContext(connection) as context:
            field.save()

        self.assertIn("vocabulary", field.get_deferred_fields())
        self.assertEqual(
            [
                query["sql"]
                for query in context.captured_queries
                if "flow_annotationvalue" in query["sql"]
            ],
            [],
        )
        stored = AnnotationField.objects.get(pk=self.field.pk)
        self.assertEqual(stored.label, "New label")
        self.assertEqual(stored.vocabulary, {"a": "A", "b": "B", "c": "C"})
        self.assertEqual(self._labels(), ["A", "B", "C", "A"])

    def test_only_loaded_field_saves_and_loads_deferred_fields(self):
        """A field loaded with only some fields saves and loads the others."""
        field = AnnotationField.objects.only("name").get(pk=self.field.pk)
        field.name = "renamed"
        field.save()

        self.assertEqual(field.vocabulary, {"a": "A", "b": "B", "c": "C"})
        self.assertEqual(field.type, AnnotationType.STRING.value)
        self.assertEqual(AnnotationField.objects.get(pk=self.field.pk).name, "renamed")
        self.assertEqual(self._labels(), ["A", "B", "C", "A"])


class AnnotationFieldRelabelConcurrencyTest(TransactionTestCase):
    """Test relabelling values that a concurrent transaction changes."""

    def setUp(self):
        super().setUp()
        group = AnnotationGroup.objects.create(
            name="group", label="Annotation group", sort_order=1
        )
        self.field = AnnotationField.objects.create(
            name="field",
            label="field",
            type=AnnotationType.STRING.value,
            sort_order=1,
            group=group,
            vocabulary={"a": "A"},
        )
        entity = Entity.objects.create(name="Entity", contributor=self.contributor)
        self.value = AnnotationValue.objects.create(
            entity=entity, field=self.field, value="a", contributor=self.contributor
        )

    def _wait_for_lock_wait(self, pid: int):
        """Wait until the connection with the given backend pid waits for a lock."""
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            with connection.cursor() as cursor:
                cursor.execute(
                    "SELECT wait_event_type FROM pg_stat_activity WHERE pid = %s",
                    [pid],
                )
                if cursor.fetchone()[0] == "Lock":
                    return
            time.sleep(0.05)
        self.fail("The connection does not wait for a lock.")

    def test_relabel_waiting_for_concurrent_delete_skips_deleted_value(self):
        deleted = threading.Event()
        release = threading.Event()
        relabel_started = threading.Event()
        relabel_pid = []
        errors = []

        def delete():
            try:
                with transaction.atomic():
                    AnnotationValue.all_objects.filter(pk=self.value.pk).update(
                        deleted=True
                    )
                    deleted.set()
                    release.wait(timeout=10)
            except Exception as error:
                errors.append(error)
            finally:
                connection.close()

        def relabel():
            try:
                with connection.cursor() as cursor:
                    cursor.execute("SELECT pg_backend_pid()")
                    relabel_pid.append(cursor.fetchone()[0])
                relabel_started.set()
                field = AnnotationField.objects.get(pk=self.field.pk)
                field.vocabulary = {"a": "A2"}
                field.save()
            except Exception as error:
                errors.append(error)
            finally:
                connection.close()

        delete_thread = threading.Thread(target=delete)
        relabel_thread = threading.Thread(target=relabel)
        delete_thread.start()
        try:
            self.assertTrue(deleted.wait(timeout=10))
            relabel_thread.start()
            self.assertTrue(relabel_started.wait(timeout=10))
            # The relabel waits for the lock on the value that the delete holds.
            self._wait_for_lock_wait(relabel_pid[0])
        finally:
            release.set()
            delete_thread.join()
            if relabel_thread.ident is not None:
                relabel_thread.join()

        self.assertEqual(errors, [])
        # The value was deleted before the relabel could change it, so the history
        # keeps the label it had.
        self.assertEqual(AnnotationValue.all_objects.get(pk=self.value.pk).label, "A")

    def test_concurrent_vocabulary_saves_relabel_to_last_vocabulary(self):
        """A save waiting for a concurrent save compares with its vocabulary."""
        # Loaded before the first save changes the vocabulary.
        stale_field = AnnotationField.objects.get(pk=self.field.pk)
        saved = threading.Event()
        release = threading.Event()
        second_started = threading.Event()
        second_pid = []
        errors = []

        def first_save():
            try:
                with transaction.atomic():
                    field = AnnotationField.objects.get(pk=self.field.pk)
                    field.vocabulary = {"a": "A2"}
                    field.save()
                    saved.set()
                    release.wait(timeout=10)
            except Exception as error:
                errors.append(error)
            finally:
                connection.close()

        def second_save():
            try:
                with connection.cursor() as cursor:
                    cursor.execute("SELECT pg_backend_pid()")
                    second_pid.append(cursor.fetchone()[0])
                second_started.set()
                stale_field.vocabulary = {"a": "A"}
                stale_field.save()
            except Exception as error:
                errors.append(error)
            finally:
                connection.close()

        first_thread = threading.Thread(target=first_save)
        second_thread = threading.Thread(target=second_save)
        first_thread.start()
        try:
            self.assertTrue(saved.wait(timeout=10))
            second_thread.start()
            self.assertTrue(second_started.wait(timeout=10))
            # The second save waits for the lock on the field that the first holds.
            self._wait_for_lock_wait(second_pid[0])
        finally:
            release.set()
            first_thread.join()
            if second_thread.ident is not None:
                second_thread.join()

        self.assertEqual(errors, [])
        self.assertEqual(
            AnnotationField.objects.get(pk=self.field.pk).vocabulary, {"a": "A"}
        )
        self.assertEqual(AnnotationValue.objects.get(pk=self.value.pk).label, "A")


class AnnotationFieldChangeConcurrencyTest(TransactionTestCase):
    """Test writing annotation values while their field changes."""

    def setUp(self):
        super().setUp()
        self.collection = Collection.objects.create(
            name="Collection", contributor=self.contributor
        )
        group = AnnotationGroup.objects.create(
            name="group", label="Annotation group", sort_order=1
        )
        self.field = AnnotationField.objects.create(
            name="field",
            label="field",
            type=AnnotationType.STRING.value,
            sort_order=1,
            group=group,
            vocabulary={"a": "A", "b": "B", "c": "C"},
        )
        self.other_field = AnnotationField.objects.create(
            name="other",
            label="other",
            type=AnnotationType.STRING.value,
            sort_order=2,
            group=group,
        )
        self.collection.annotation_fields.add(self.field, self.other_field)
        self.annotated = Entity.objects.create(
            name="Annotated", contributor=self.contributor, collection=self.collection
        )
        AnnotationValue.objects.create(
            entity=self.annotated,
            field=self.field,
            value="a",
            contributor=self.contributor,
        )
        self.entity = Entity.objects.create(
            name="Entity", contributor=self.contributor, collection=self.collection
        )

    def _run_concurrently(self, first, second) -> tuple[list, list]:
        """Run the transactions so that the second one waits for the first.

        The first transaction stays open until the second one waits for a lock,
        or fails the test when it does not. The functions get no arguments and
        run in their own threads and transactions.

        :return: the errors of the first and of the second transaction.
        """
        first_done = threading.Event()
        release = threading.Event()
        second_started = threading.Event()
        second_pid = []
        first_errors, second_errors = [], []

        def run_first():
            try:
                with transaction.atomic():
                    try:
                        first()
                    finally:
                        first_done.set()
                    release.wait(timeout=10)
            except Exception as error:
                first_errors.append(error)
            finally:
                connection.close()

        def run_second():
            try:
                with transaction.atomic():
                    with connection.cursor() as cursor:
                        cursor.execute("SELECT pg_backend_pid()")
                        second_pid.append(cursor.fetchone()[0])
                    second_started.set()
                    second()
            except Exception as error:
                second_errors.append(error)
            finally:
                connection.close()

        first_thread = threading.Thread(target=run_first)
        second_thread = threading.Thread(target=run_second)
        first_thread.start()
        try:
            self.assertTrue(first_done.wait(timeout=10))
            self.assertEqual(first_errors, [])
            second_thread.start()
            self.assertTrue(second_started.wait(timeout=10))
            self._wait_for_lock_wait(second_pid[0])
        finally:
            release.set()
            first_thread.join()
            if second_thread.ident is not None:
                second_thread.join()
        return first_errors, second_errors

    def _wait_for_lock_wait(self, pid: int):
        """Wait until the connection with the given backend pid waits for a lock."""
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            with connection.cursor() as cursor:
                cursor.execute(
                    "SELECT wait_event_type FROM pg_stat_activity WHERE pid = %s",
                    [pid],
                )
                row = cursor.fetchone()
                if row is None:
                    self.fail("The connection finished without waiting for a lock.")
                if row[0] == "Lock":
                    return
            time.sleep(0.05)
        self.fail("The connection does not wait for a lock.")

    def _change_vocabulary(self, vocabulary: dict[str, str]):
        """Return a function that saves the field with the given vocabulary."""

        def change():
            field = AnnotationField.objects.get(pk=self.field.pk)
            field.vocabulary = vocabulary
            field.save()

        return change

    def _add_annotations(self, values: dict[AnnotationField, Any]):
        """Return a function that writes the values with ``add_annotations``.

        The fields are the instances loaded before the transaction starts, as a
        request loads them before it writes.
        """

        def write():
            AnnotationValue.objects.add_annotations(
                [
                    {
                        "field": field,
                        "entity": self.entity,
                        "value": value,
                        "contributor": self.contributor,
                    }
                    for field, value in values.items()
                ]
            )

        return write

    def _save_value(self, value: Any):
        """Return a function that writes the value with ``AnnotationValue.save``."""
        annotation_value = AnnotationValue(
            entity=self.entity,
            field=self.field,
            value=value,
            contributor=self.contributor,
        )
        return annotation_value.save

    def _live_values(self) -> dict[int, tuple[Any, Any]]:
        """Return the value and label of the live values by entity id."""
        return {
            value.entity_id: (value.value, value.label)
            for value in AnnotationValue.objects.filter(field=self.field)
        }

    def _assert_value_rejected(self, writer):
        """Assert the writer waiting for the removal of 'c' is rejected."""
        first_errors, second_errors = self._run_concurrently(
            self._change_vocabulary({"a": "A", "b": "B"}), writer
        )
        self.assertEqual(first_errors, [])
        self.assertEqual(len(second_errors), 1)
        self.assertIsInstance(second_errors[0], ValidationError)
        self.field.refresh_from_db()
        self.assertEqual(self.field.vocabulary, {"a": "A", "b": "B"})
        self.assertEqual(self._live_values(), {self.annotated.pk: ("a", "A")})

    def _assert_change_rejected(self, writer):
        """Assert the removal of 'c' waiting for the writer of 'c' is rejected."""
        first_errors, second_errors = self._run_concurrently(
            writer, self._change_vocabulary({"a": "A", "b": "B"})
        )
        self.assertEqual(first_errors, [])
        self.assertEqual(len(second_errors), 1)
        self.assertIsInstance(second_errors[0], ValidationError)
        self.field.refresh_from_db()
        self.assertEqual(self.field.vocabulary, {"a": "A", "b": "B", "c": "C"})
        self.assertEqual(
            self._live_values(),
            {self.annotated.pk: ("a", "A"), self.entity.pk: ("c", "C")},
        )

    def test_add_annotations_waiting_for_vocabulary_change_is_rejected(self):
        self._assert_value_rejected(self._add_annotations({self.field: "c"}))

    def test_save_waiting_for_vocabulary_change_is_rejected(self):
        self._assert_value_rejected(self._save_value("c"))

    def test_vocabulary_change_waiting_for_add_annotations_is_rejected(self):
        self._assert_change_rejected(self._add_annotations({self.field: "c"}))

    def test_vocabulary_change_waiting_for_save_is_rejected(self):
        self._assert_change_rejected(self._save_value("c"))

    def test_add_annotations_waiting_for_relabel_uses_new_label(self):
        first_errors, second_errors = self._run_concurrently(
            self._change_vocabulary({"a": "A2", "b": "B", "c": "C"}),
            self._add_annotations({self.field: "a"}),
        )
        self.assertEqual((first_errors, second_errors), ([], []))
        self.assertEqual(
            self._live_values(),
            {self.annotated.pk: ("a", "A2"), self.entity.pk: ("a", "A2")},
        )

    def test_save_waiting_for_relabel_uses_new_label(self):
        first_errors, second_errors = self._run_concurrently(
            self._change_vocabulary({"a": "A2", "b": "B", "c": "C"}),
            self._save_value("a"),
        )
        self.assertEqual((first_errors, second_errors), ([], []))
        self.assertEqual(
            self._live_values(),
            {self.annotated.pk: ("a", "A2"), self.entity.pk: ("a", "A2")},
        )

    def test_add_annotations_waiting_for_type_change_is_rejected(self):
        def change_type():
            field = AnnotationField.objects.get(pk=self.other_field.pk)
            field.type = AnnotationType.INTEGER.value
            field.save()

        first_errors, second_errors = self._run_concurrently(
            change_type, self._add_annotations({self.other_field: "text"})
        )
        self.assertEqual(first_errors, [])
        self.assertEqual(len(second_errors), 1)
        self.assertIsInstance(second_errors[0], ValidationError)
        self.assertFalse(
            AnnotationValue.objects.filter(field=self.other_field).exists()
        )

    def _assert_relabel_and_write_finish(self, relabel_first: bool):
        """Assert the value written with a relabel gets the new label.

        The write of two fields replaces a value that the relabel changes, so
        each transaction waits for the other's locks.
        """
        AnnotationValue.objects.create(
            entity=self.entity,
            field=self.field,
            value="a",
            contributor=self.contributor,
        )
        write = self._add_annotations({self.field: "b", self.other_field: "x"})
        relabel = self._change_vocabulary({"a": "A2", "b": "B2", "c": "C"})
        first, second = (relabel, write) if relabel_first else (write, relabel)
        first_errors, second_errors = self._run_concurrently(first, second)
        self.assertEqual((first_errors, second_errors), ([], []))
        self.assertEqual(self._live_values()[self.entity.pk], ("b", "B2"))

    def test_add_annotations_of_two_fields_waiting_for_relabel_use_new_label(self):
        self._assert_relabel_and_write_finish(relabel_first=True)

    def test_relabel_waiting_for_add_annotations_relabels_new_value(self):
        self._assert_relabel_and_write_finish(relabel_first=False)

    def test_duplicate_waiting_for_relabel_copies_new_label(self):
        self.collection.set_permission(Permission.EDIT, self.contributor)

        def duplicate():
            bulk_duplicate_entity(
                Entity.objects.filter(pk=self.annotated.pk),
                inherit_collection=True,
                contributor=self.contributor,
            )

        first_errors, second_errors = self._run_concurrently(
            self._change_vocabulary({"a": "A2", "b": "B", "c": "C"}), duplicate
        )
        self.assertEqual((first_errors, second_errors), ([], []))
        copy = Entity.objects.exclude(pk__in=[self.annotated.pk, self.entity.pk]).get()
        self.assertEqual(self._live_values()[copy.pk], ("a", "A2"))

    def test_duplicate_of_replaced_value_waiting_for_vocabulary_change_is_rejected(
        self,
    ):
        """Reject a copy of a value that was replaced before its term was removed.

        The duplication reads the source value 'c' before it waits for the
        field, so the change of the field never sees that value.
        """
        self.collection.set_permission(Permission.EDIT, self.contributor)
        AnnotationValue.objects.create(
            entity=self.annotated,
            field=self.field,
            value="c",
            contributor=self.contributor,
        )

        def replace_value_and_remove_term():
            AnnotationValue.objects.create(
                entity=self.annotated,
                field=self.field,
                value="a",
                contributor=self.contributor,
            )
            self._change_vocabulary({"a": "A", "b": "B"})()

        def duplicate():
            bulk_duplicate_entity(
                Entity.objects.filter(pk=self.annotated.pk),
                inherit_collection=True,
                contributor=self.contributor,
            )

        first_errors, second_errors = self._run_concurrently(
            replace_value_and_remove_term, duplicate
        )
        self.assertEqual(first_errors, [])
        self.assertEqual(len(second_errors), 1)
        self.assertIsInstance(second_errors[0], ValidationError)
        self.assertFalse(
            Entity.objects.exclude(pk__in=[self.annotated.pk, self.entity.pk]).exists()
        )
        self.assertEqual(self._live_values(), {self.annotated.pk: ("a", "A")})


class FilterAnnotations(TestCase):
    """Test filtering Entities by annotation values."""

    def setUp(self):
        """Prepare the test entity and annotation values."""
        super().setUp()

        self.viewset = EntityViewSet.as_view(actions={"get": "list"})
        self.entity1: Entity = Entity.objects.create(
            name="E1", contributor=self.contributor
        )
        entity2: Entity = Entity.objects.create(name="E2", contributor=self.contributor)
        self.entity1.set_permission(Permission.VIEW, self.contributor)
        entity2.set_permission(Permission.VIEW, self.contributor)
        annotation_group: AnnotationGroup = AnnotationGroup.objects.create(
            name="group", label="Annotation group", sort_order=1
        )

        self.fields_vocabulary = {
            AnnotationType.STRING: {
                "entIty_1": "label1 entIty_1",
                "entity_2": "label2 entity_2",
            }
        }
        self.fields = {
            annotation_type: AnnotationField.objects.create(
                name=annotation_type.value,
                label=annotation_type.value,
                type=annotation_type.value,
                sort_order=1,
                group=annotation_group,
                vocabulary=self.fields_vocabulary.get(annotation_type, None),
            )
            for annotation_type in AnnotationType
        }
        field_values: dict[AnnotationType, list[tuple[Entity, Any]]] = {
            AnnotationType.STRING: [(self.entity1, "entIty_1"), (entity2, "entity_2")],
            AnnotationType.INTEGER: [(self.entity1, 1), (entity2, 2)],
            AnnotationType.DECIMAL: [(self.entity1, 1.1), (entity2, 2.2)],
            AnnotationType.DATE: [
                (self.entity1, "1111-01-01"),
                (entity2, "2222-02-02"),
            ],
        }
        for annotation_type, values in field_values.items():
            for entity, value in values:
                field = self.fields[annotation_type]
                AnnotationValue.objects.create(
                    entity=entity,
                    field=field,
                    value=value,
                    contributor=self.contributor,
                )
        self.first_id = [self.entity1.id]
        self.second_id = [entity2.id]
        self.both_ids = [self.entity1.id, entity2.id]

    def _verify_response(self, query: str, expected_entity_ids: Sequence[int]):
        """Validate the response."""
        request = factory.get("/", {"annotations": query}, format="json")
        force_authenticate(request, self.contributor)
        response = self.viewset(request)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        received_entity_ids = [entry["id"] for entry in response.data]
        self.assertCountEqual(received_entity_ids, expected_entity_ids)

    def test_label_created(self):
        """Test label in annotation value was populated during setup."""
        for value_field in self.fields[AnnotationType.STRING].values.all():
            self.assertEqual(
                value_field.label,
                self.fields_vocabulary[AnnotationType.STRING][value_field.value],
            )

    def test_label_recomputed(self):
        """Test label is recomputed when vocabulary changes."""
        new_vocabulary = {
            "entIty_1": "entity_1 new",
            "entity_2": "label entity_2 new",
        }
        self.fields[AnnotationType.STRING].vocabulary = new_vocabulary
        self.fields[AnnotationType.STRING].save()
        for value_field in self.fields[AnnotationType.STRING].values.all():
            self.assertEqual(value_field.label, new_vocabulary[value_field.value])

    def test_revalidate_on_type_change(self):
        self.fields[AnnotationType.STRING].type = AnnotationType.INTEGER.value
        with self.assertRaises(ValidationError):
            self.fields[AnnotationType.STRING].save()

    def test_permissions(self):
        """Test filtering by string annotation values."""
        field_id = self.fields[AnnotationType.STRING].id
        self._verify_response(f"{field_id}__icontains:ent", self.both_ids)
        self.entity1.set_permission(Permission.NONE, self.contributor)
        self._verify_response(f"{field_id}__icontains:ent", self.second_id)

    def test_string(self):
        """Test filtering by string annotation values."""
        field_id = self.fields[AnnotationType.STRING].id
        self._verify_response(f"{field_id}:entity_1", [])
        self._verify_response(f"{field_id}:entIty_1", self.first_id)
        self._verify_response(f"{field_id}__icontains:entity_1", self.first_id)
        self._verify_response(f"{field_id}__icontains:ent", self.both_ids)
        # Test filtering by labels.
        self._verify_response(f"{field_id}__icontains:label", self.both_ids)
        self._verify_response(f"{field_id}__icontains:label2", self.second_id)
        self._verify_response(f"{field_id}__icontains:label1", self.first_id)

    def test_integer(self):
        """Test filtering by integer annotation values."""
        field_id = self.fields[AnnotationType.INTEGER].id
        self._verify_response(f"{field_id}:1", self.first_id)
        self._verify_response(f"{field_id}__gt:1", self.second_id)
        self._verify_response(f"{field_id}__in:1,2", self.both_ids)

    def test_decimal(self):
        """Test filtering by decimal annotation values."""
        field_id = self.fields[AnnotationType.DECIMAL].id
        self._verify_response(f"{field_id}:1.1", self.first_id)
        self._verify_response(f"{field_id}__gt:1.1", self.second_id)
        self._verify_response(f"{field_id}__in:1.1,2.2", self.both_ids)

    def test_date(self):
        """Test filtering by date annotation values."""
        field_id = self.fields[AnnotationType.DATE].id
        self._verify_response(f"{field_id}:1111-01-01", self.first_id)
        self._verify_response(f"{field_id}__gt:1111-01-01", self.second_id)
        self._verify_response(f"{field_id}__lt:3333-03-03", self.both_ids)

    def test_all_fields_included(self):
        """Check if all field types are tested.

        Assumption: test for the field type TYPE is named test_TYPE.
        """
        for annotation_type in AnnotationType:
            method_name = f"test_{annotation_type.value.lower()}"
            self.assertIn(method_name, dir(self))


class TestOrderEntityByAnnotations(TestCase):
    """Test ordering Entities by annotation values."""

    def setUp(self):
        """Prepare the test entity and annotation values."""
        super().setUp()

        self.viewset = EntityViewSet.as_view(actions={"get": "list"})
        entity1: Entity = Entity.objects.create(name="E1", contributor=self.contributor)
        entity2: Entity = Entity.objects.create(name="E2", contributor=self.contributor)
        entity1.set_permission(Permission.VIEW, self.contributor)
        entity2.set_permission(Permission.VIEW, self.contributor)
        annotation_group: AnnotationGroup = AnnotationGroup.objects.create(
            name="group", label="Annotation group", sort_order=1
        )
        self.fields = {
            annotation_type: AnnotationField.objects.create(
                name=annotation_type.value,
                label=annotation_type.value,
                type=annotation_type.value,
                sort_order=1,
                group=annotation_group,
            )
            for annotation_type in AnnotationType
        }
        field_values: dict[AnnotationType, list[tuple[Entity, Any]]] = {
            AnnotationType.STRING: [(entity1, "abc"), (entity2, "bc")],
            AnnotationType.INTEGER: [(entity1, 2), (entity2, 10)],
            AnnotationType.DECIMAL: [(entity1, 2.2), (entity2, 10.1)],
            AnnotationType.DATE: [(entity1, "1111-01-01"), (entity2, "2222-02-02")],
        }
        for annotation_type, values in field_values.items():
            for entity, value in values:
                field = self.fields[annotation_type]
                AnnotationValue.objects.create(
                    entity=entity,
                    field=field,
                    value=value,
                    contributor=self.contributor,
                )
        self.first_id = [entity1.id]
        self.second_id = [entity2.id]
        self.both_ids = [entity1.id, entity2.id]

    def _verify_response(self, query: str, expected_entity_ids: Sequence[int]):
        """Validate the response."""
        request = factory.get("/", {"ordering": query}, format="json")
        force_authenticate(request, self.contributor)
        response = self.viewset(request)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        received_entity_ids = [entry["id"] for entry in response.data]
        self.assertEqual(received_entity_ids, expected_entity_ids)

    def test_string(self):
        """Test ordering by string annotation values."""
        field_id = self.fields[AnnotationType.STRING].id
        self._verify_response(f"annotations__{field_id}", self.both_ids)
        self._verify_response(
            f"-annotations__{field_id}", list(reversed(self.both_ids))
        )
        # Test filtering respects labels.
        field = self.fields[AnnotationType.STRING]
        field.vocabulary = {"abc": "bc", "bc": "abc"}
        field.save()
        self._verify_response(f"-annotations__{field_id}", self.both_ids)
        self._verify_response(f"annotations__{field_id}", list(reversed(self.both_ids)))

    def test_integer(self):
        """Test filtering by integer annotation values."""
        field_id = self.fields[AnnotationType.INTEGER].id
        self._verify_response(f"annotations__{field_id}", self.both_ids)
        self._verify_response(
            f"-annotations__{field_id}", list(reversed(self.both_ids))
        )

    def test_decimal(self):
        """Test filtering by decimal annotation values."""
        field_id = self.fields[AnnotationType.DECIMAL].id
        self._verify_response(f"annotations__{field_id}", self.both_ids)
        self._verify_response(
            f"-annotations__{field_id}", list(reversed(self.both_ids))
        )

    def test_date(self):
        """Test filtering by date annotation values."""
        field_id = self.fields[AnnotationType.DATE].id
        self._verify_response(f"annotations__{field_id}", self.both_ids)
        self._verify_response(
            f"-annotations__{field_id}", list(reversed(self.both_ids))
        )

    def test_multi(self):
        """Test filtering by multiple annotation field values."""
        field1 = self.fields[AnnotationType.STRING]
        field2 = self.fields[AnnotationType.INTEGER]
        self._verify_response(
            f"annotations__{field1.id},annotations__{field2.id}", self.both_ids
        )
        self._verify_response(
            f"annotations__{field1.id},-annotations__{field2.id}", self.both_ids
        )
        self._verify_response(
            f"-annotations__{field1.id},-annotations__{field2.id}",
            list(reversed(self.both_ids)),
        )
        # Test ordering when first values are same.
        value = AnnotationValue.objects.get(
            field=field1, _value={"value": "abc", "label": "abc"}
        )
        value.value = "bc"
        value.save()
        self._verify_response(
            f"annotations__{field1.id},annotations__{field2.id}", self.both_ids
        )
        self._verify_response(
            f"annotations__{field1.id},-annotations__{field2.id}",
            list(reversed(self.both_ids)),
        )

    def test_all_fields_included(self):
        """Check if all field types are tested.

        Assumption: test for the field type TYPE is named test_TYPE.
        """
        for annotation_type in AnnotationType:
            method_name = f"test_{annotation_type.value.lower()}"
            self.assertIn(method_name, dir(self))


class AnnotationViewSetsTest(TestCase):

    NOT_FOUND = "No AnnotationValue matches the given query."

    def setUp(self):
        super().setUp()

        self.anonymous = get_anonymous_user()
        self.collection1: Collection = Collection.objects.create(
            name="Test Collection 1",
            contributor=self.contributor,
        )
        self.collection2: Collection = Collection.objects.create(
            name="Test Collection 2", contributor=self.contributor
        )
        self.entity1: Entity = Entity.objects.create(
            name="Test entity 1",
            contributor=self.contributor,
            collection=self.collection1,
        )
        self.entity2: Entity = Entity.objects.create(
            name="Test entity 2",
            contributor=self.contributor,
            collection=self.collection2,
        )

        self.collection1.set_permission(Permission.EDIT, self.contributor)
        self.collection2.set_permission(Permission.VIEW, self.contributor)

        self.annotation_group1: AnnotationGroup = AnnotationGroup.objects.create(
            name="group1", label="Annotation group 1", sort_order=2
        )
        self.annotation_group2: AnnotationGroup = AnnotationGroup.objects.create(
            name="group2", label="Annotation group 2", sort_order=1
        )

        AnnotationField.objects.create(
            name="field1",
            label="Annotation field 1",
            sort_order=2,
            group=self.annotation_group1,
            type="STRING",
            vocabulary={"string": "label string", "another": "Another one"},
        )

        self.annotation_field1: AnnotationField = AnnotationField.objects.create(
            name="field1",
            label="Annotation field 1",
            sort_order=2,
            group=self.annotation_group1,
            type="STRING",
            vocabulary={"string": "label string", "another": "Another one"},
            version="1.0.0",
        )

        self.annotation_field2: AnnotationField = AnnotationField.objects.create(
            name="field2",
            label="Annotation field 2",
            sort_order=1,
            group=self.annotation_group2,
            type="INTEGER",
        )
        self.annotation_field1.collection.add(self.collection1)
        self.annotation_field2.collection.add(self.collection2)

        self.preset1: AnnotationPreset = AnnotationPreset.objects.create(
            name="Preset 1", contributor=self.contributor
        )
        self.preset2: AnnotationPreset = AnnotationPreset.objects.create(
            name="Preset 2", contributor=self.contributor
        )

        self.preset1.fields.add(self.annotation_field1, self.annotation_field2)
        self.preset2.fields.add(self.annotation_field2)

        self.preset_viewset = AnnotationPresetViewSet.as_view(actions={"get": "list"})
        self.annotationfield_viewset = AnnotationFieldViewSet.as_view(
            actions={"get": "list"}
        )

        self.annotationvalue_viewset = AnnotationValueViewSet.as_view(
            actions={
                "get": "list",
                "post": "create",
                "patch": "partial_update",
                "delete": "destroy",
            }
        )
        self.annotation_value1: AnnotationValue = AnnotationValue.objects.create(
            entity=self.entity1,
            field=self.annotation_field1,
            value="string",
            contributor=self.contributor,
        )
        self.annotation_value2: AnnotationValue = AnnotationValue.objects.create(
            entity=self.entity2,
            field=self.annotation_field2,
            value=2,
            contributor=self.contributor,
        )

    def test_create_annotation_value(self):
        """Test creating new annotation value objects."""
        field = AnnotationField.objects.create(
            name="field3",
            label="Annotation field 3",
            sort_order=1,
            group=self.annotation_group1,
            type=AnnotationType.INTEGER.value,
        )

        self.client = APIClient()
        path = reverse("resolwe-api:annotationvalue-list")
        values = {
            "entity": self.entity1.pk,
            "field": field.pk,
            "value": -1,
        }
        values_count = AnnotationValue.objects.count()

        # Unauthenticated request.
        response = self.client.post(path, values, format="json")
        self.assertEqual(response.status_code, status.HTTP_403_FORBIDDEN)
        self.assertAlmostEqual(values_count, AnnotationValue.objects.count())

        # Authenticated request.
        self.client.force_authenticate(self.contributor)
        response = self.client.post(path, values, format="json")
        self.assertEqual(response.status_code, status.HTTP_201_CREATED)
        created_value = AnnotationValue.objects.get(pk=response.data["id"])
        self.assertEqual(created_value.entity, self.entity1)
        self.assertEqual(created_value.field, field)
        self.assertEqual(created_value.value, -1)
        self.assertAlmostEqual(values_count + 1, AnnotationValue.objects.count())

        # Bulk create, no permission on entity 2.
        AnnotationValue.all_objects.all().delete()
        values = [
            {
                "entity": self.entity1.pk,
                "field": field.pk,
                "value": -1,
                "contributor": self.contributor.pk,
            },
            {
                "entity": self.entity2.pk,
                "field": field.pk,
                "value": -2,
                "contributor": self.contributor.pk,
            },
        ]
        response = self.client.post(path, values, format="json")
        self.assertEqual(response.status_code, status.HTTP_403_FORBIDDEN)
        self.assertAlmostEqual(0, AnnotationValue.objects.count())

        # Bulk create, edit permission on both entities.
        self.collection2.set_permission(Permission.EDIT, self.contributor)
        self.client.force_authenticate(self.contributor)
        response = self.client.post(path, values, format="json")
        self.assertEqual(response.status_code, status.HTTP_201_CREATED)
        expected = AnnotationValueSerializer(
            AnnotationValue.objects.all(), many=True
        ).data
        self.assertCountEqual(response.data, expected)

        # Bulk create, request for same entity and field.
        values = [
            {
                "entity": self.entity1.pk,
                "field": field.pk,
                "value": -10,
                "contributor": self.contributor.pk,
            },
            {
                "entity": self.entity1.pk,
                "field": field.pk,
                "value": -20,
                "contributor": self.contributor.pk,
            },
        ]
        response = self.client.post(path, values, format="json")
        self.assertContains(
            response,
            "Duplicate annotation values for the same entity and field.",
            status_code=status.HTTP_400_BAD_REQUEST,
        )
        self.assertEqual(
            AnnotationValue.objects.get(entity=self.entity1, field=field).value, -1
        )
        self.assertEqual(
            AnnotationValue.objects.get(entity=self.entity2, field=field).value, -2
        )
        self.assertEqual(AnnotationValue.objects.count(), 2)

        # Authenticated request, no permission.
        values = [
            {
                "entity": self.entity1.pk,
                "field": field.pk,
                "value": -10,
                "contributor": self.contributor.pk,
            },
            {
                "entity": self.entity2.pk,
                "field": field.pk,
                "value": -20,
                "contributor": self.contributor.pk,
            },
        ]
        AnnotationValue.objects.all().delete()
        self.entity1.collection.set_permission(Permission.NONE, self.contributor)
        response = self.client.post(path, values, format="json")
        self.assertEqual(response.status_code, status.HTTP_403_FORBIDDEN)
        self.assertAlmostEqual(0, AnnotationValue.objects.count())

    def test_update_annotation_value(self):
        """Test updating new annotation value objects."""
        client = APIClient()
        path = reverse(
            "resolwe-api:annotationvalue-detail", args=[self.annotation_value1.pk]
        )
        values = {"id": self.annotation_value1.pk, "value": "another"}

        # Unauthenticated request.
        response = client.patch(path, values, format="json")
        self.assertContains(
            response,
            "Partial updates are not supported.",
            status_code=status.HTTP_405_METHOD_NOT_ALLOWED,
        )

        # Authenticated request.
        client.force_authenticate(self.contributor)
        response = client.patch(path, values, format="json")
        self.assertContains(
            response,
            "Partial updates are not supported.",
            status_code=status.HTTP_405_METHOD_NOT_ALLOWED,
        )

        # Single / bulk update with put.
        self.entity1.collection.set_permission(Permission.EDIT, self.contributor)
        path = reverse("resolwe-api:annotationvalue-list")
        client = APIClient()
        values = [
            {
                "entity": self.entity1.pk,
                "field": self.annotation_field1.pk,
                "value": -1,
            }
        ]

        # Unauthenticated request.
        response = client.put(path, values, format="json")
        self.assertEqual(response.status_code, status.HTTP_403_FORBIDDEN)
        self.assertEqual(
            response.data,
            {"detail": "You do not have permission to perform this action."},
        )

        # Authenticated request with validation error.
        client.force_authenticate(self.contributor)
        response = client.put(path, values, format="json")
        self.annotation_value1.refresh_from_db()

        self.assertEqual(response.status_code, status.HTTP_400_BAD_REQUEST)
        self.assertEqual(
            response.data["error"],
            [
                "The value '-1' is not of the expected type 'str'.",
                f"The value '-1' is not valid for the field {self.annotation_field1}.",
            ],
        )
        self.assertEqual(self.annotation_value1.value, "string")
        self.assertEqual(AnnotationValue.objects.count(), 2)

        # Authenticated request without validation error.
        values[0]["value"] = "another"
        response = client.put(path, values, format="json")
        new_value = AnnotationValue.objects.get(
            entity=self.annotation_value1.entity, field=self.annotation_value1.field
        )
        self.annotation_value1.refresh_from_db()
        expected = AnnotationValueSerializer([new_value], many=True).data
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(response.data, expected)
        self.assertEqual(AnnotationValue.objects.count(), 2)
        self.assertEqual(self.annotation_value1.value, "string")

        # Deleting already deleted value.
        new_value = AnnotationValue.objects.get(
            field=self.annotation_value1.field, entity=self.annotation_value1.entity
        )
        new_value.deleted = True
        new_value.save()
        values = [
            {
                "entity": self.entity1.pk,
                "field": self.annotation_field1.pk,
                "value": None,
            }
        ]
        response = client.put(path, values, format="json")
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(response.data, [])
        self.assertEqual(AnnotationValue.objects.count(), 1)
        new_value.deleted = False
        new_value.save()

        # Multi with validation error.
        values = [
            {
                "field": self.annotation_field2.pk,
                "value": 1,
                "entity": self.entity1.pk,
            },
            {
                "field": self.annotation_field2.pk,
                "value": "string",
                "entity": self.entity1.pk,
            },
        ]
        response = client.put(path, values, format="json")
        self.assertContains(
            response,
            "Duplicate annotation values for the same entity and field.",
            status_code=status.HTTP_400_BAD_REQUEST,
        )

        # Multi.
        values = [
            {
                "field": self.annotation_field2.pk,
                "value": 1,
                "entity": self.entity1.pk,
            },
            {
                "field": self.annotation_field1.pk,
                "value": "string",
                "entity": self.entity1.pk,
            },
        ]

        response = client.put(path, values, format="json")
        self.annotation_value1.refresh_from_db()
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        created_value = AnnotationValue.objects.get(
            entity=self.entity1, field=self.annotation_field2
        )
        updated_value = AnnotationValue.objects.get(
            entity=self.annotation_value1.entity, field=self.annotation_value1.field
        )
        expected = AnnotationValueSerializer(
            [updated_value, created_value], many=True
        ).data
        self.assertCountEqual(response.data, expected)
        self.assertEqual(updated_value.value, "string")
        self.assertEqual(updated_value.label, "label string")
        self.assertEqual(AnnotationValue.objects.count(), 3)

        # Multi + delete.
        values = [
            {
                "field": self.annotation_field2.pk,
                "value": 2,
                "entity": self.entity1.pk,
            },
            {
                "field": self.annotation_field1.pk,
                "value": None,
                "entity": self.entity1.pk,
            },
        ]
        response = client.put(path, values, format="json")
        updated_value = AnnotationValue.objects.get(
            entity=created_value.entity, field=created_value.field
        )
        expected = AnnotationValueSerializer([updated_value], many=True).data
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertCountEqual(response.data, expected)
        with self.assertRaises(AnnotationValue.DoesNotExist):
            AnnotationValue.objects.filter(
                entity=self.annotation_value1.entity,
                field=self.annotation_value1.field,
            ).get()
        created_value = AnnotationValue.objects.get(
            entity=created_value.entity, field=created_value.field
        )
        self.assertEqual(created_value.value, 2)
        self.assertEqual(created_value.label, 2)

    def test_delete_annotation_value(self):
        """Test deleting annotation value objects."""
        client = APIClient()
        path = reverse(
            "resolwe-api:annotationvalue-detail", args=[self.annotation_value1.pk]
        )
        # Unauthenticated request, no view permission.
        response = client.delete(path, format="json")
        self.assertContains(
            response, self.NOT_FOUND, status_code=status.HTTP_404_NOT_FOUND
        )

        # Unauthenticated request, view permission.
        self.annotation_value1.entity.collection.set_permission(
            Permission.VIEW, get_anonymous_user()
        )
        response = client.delete(path, format="json")
        self.assertEqual(response.status_code, status.HTTP_403_FORBIDDEN)
        self.assertEqual(
            response.data,
            {"detail": "Authentication credentials were not provided."},
        )

        # Unauthenticated request, edit permission.
        self.annotation_value1.entity.collection.set_permission(
            Permission.EDIT, get_anonymous_user()
        )
        response = client.delete(path, format="json")
        self.assertEqual(response.status_code, status.HTTP_204_NO_CONTENT)
        with self.assertRaises(AnnotationValue.DoesNotExist):
            self.annotation_value1.refresh_from_db()
        self.annotation_value1: AnnotationValue = AnnotationValue.objects.create(
            entity=self.entity1,
            field=self.annotation_field1,
            value="string",
            contributor=self.contributor,
        )
        path = reverse(
            "resolwe-api:annotationvalue-detail", args=[self.annotation_value1.pk]
        )

        # Authenticated request.
        client.force_authenticate(self.contributor)
        response = client.delete(path, format="json")
        self.assertEqual(response.status_code, status.HTTP_204_NO_CONTENT)
        with self.assertRaises(AnnotationValue.DoesNotExist):
            self.annotation_value1.refresh_from_db()

        # Authenticated request, view permission.
        path = reverse(
            "resolwe-api:annotationvalue-detail", args=[self.annotation_value2.pk]
        )
        self.annotation_value2.entity.collection.set_permission(
            Permission.VIEW, self.contributor
        )
        response = client.delete(path, format="json")
        self.assertEqual(response.status_code, status.HTTP_403_FORBIDDEN)
        self.assertEqual(
            response.data,
            {"detail": "You do not have permission to perform this action."},
        )

        # Authenticated request, no permission.
        self.annotation_value2.entity.collection.set_permission(
            Permission.NONE, self.contributor
        )
        response = client.delete(path, format="json")
        self.assertContains(
            response, self.NOT_FOUND, status_code=status.HTTP_404_NOT_FOUND
        )

    def test_annotate_path(self):
        """Test annotate entity queryset."""
        entities = Entity.objects.all().annotate_path("group1.field1")
        first = entities.get(pk=self.entity1.pk)
        second = entities.get(pk=self.entity2.pk)
        self.assertEqual(first.group1_field1, "string")
        self.assertIsNone(second.group1_field1)

    def test_filter_value_by_group_name(self):
        # Unauthenticated request, no permissions.
        request = factory.get(
            "/", {"field__group__name": self.annotation_group1.name}, format="json"
        )
        response = self.annotationvalue_viewset(request)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 0)

        self.annotation_value1.entity.collection.set_permission(
            Permission.VIEW, get_anonymous_user()
        )
        response = self.annotationvalue_viewset(request)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 1)

        # Authenticated request without entity filter.
        force_authenticate(request, self.contributor)
        response = self.annotationvalue_viewset(request)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 1)

        # Requests with entity filter.
        self.annotation_value1.entity.collection.set_permission(
            Permission.NONE, get_anonymous_user()
        )
        request = factory.get(
            "/",
            {
                "entity": self.entity1.pk,
                "field__group__name": self.annotation_group1.name,
            },
            format="json",
        )
        response = self.annotationvalue_viewset(request)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(response.data, [])

        # Proper authenticated request.
        force_authenticate(request, self.contributor)
        response = self.annotationvalue_viewset(request)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 1)
        self.assertEqual(response.data[0]["id"], self.annotation_value1.id)

    def test_filter_field_by_entity(self):
        """Filter fields by entity"""
        # Unauthenticated request, no permissions to entity.
        request = factory.get("/", {"entity": self.entity1.pk}, format="json")
        response: Response = self.annotationfield_viewset(request)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 0)

        # Authenticated request, permissions to entity.
        force_authenticate(request, self.contributor)
        response = self.annotationfield_viewset(request)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 1)
        self.assertEqual(response.data[0]["name"], self.annotation_field1.name)

    def test_created_field(self):
        """Test created field is present in the response."""
        request = factory.get("/", {"entity": self.entity1.pk}, format="json")
        force_authenticate(request, self.contributor)
        response = self.annotationvalue_viewset(request)
        self.assertTrue(response.status_code, status.HTTP_200_OK)
        self.assertTrue(len(response.data), 1)
        self.assertEqual(
            datetime.strptime(response.data[0]["created"], "%Y-%m-%dT%H:%M:%S.%f%z"),
            self.annotation_value1.created,
        )

    def test_filter_created_field(self):
        """Test filtering by created time."""
        self.annotation_value1.created = now()
        self.annotation_value1.save()
        request = factory.get(
            "/", {"created__gte": self.annotation_value1.created}, format="json"
        )
        force_authenticate(request, self.contributor)
        result1 = self.annotationvalue_viewset(request).data
        request = factory.get(
            "/", {"created__lt": self.annotation_value1.created}, format="json"
        )
        force_authenticate(request, self.contributor)
        result2 = self.annotationvalue_viewset(request).data
        self.assertEqual(len(result1), 1)
        self.assertEqual(len(result2), 1)
        self.assertEqual(result1[0]["id"], self.annotation_value1.pk)
        self.assertEqual(result2[0]["id"], self.annotation_value2.pk)

    def test_sort_values_created(self):
        """Test annotation values can be ordered by created field."""
        request = factory.get("/", {"ordering": "created"}, format="json")
        force_authenticate(request, self.contributor)
        order1 = self.annotationvalue_viewset(request).data
        request = factory.get("/", {"ordering": "-created"}, format="json")
        force_authenticate(request, self.contributor)
        order2 = self.annotationvalue_viewset(request).data
        self.assertEqual(len(order1), 2)
        self.assertListEqual(order1, list(reversed(order2)))
        # Test that ordering by modified works as well.
        request = factory.get("/", {"ordering": "modified"}, format="json")
        force_authenticate(request, self.contributor)
        order3 = self.annotationvalue_viewset(request).data
        request = factory.get("/", {"ordering": "-modified"}, format="json")
        force_authenticate(request, self.contributor)
        order4 = self.annotationvalue_viewset(request).data
        self.assertEqual(len(order3), 2)
        self.assertListEqual(order3, list(reversed(order4)))
        self.assertEqual(order1, order3)
        self.assertEqual(order2, order4)

    def test_list_filter_preset(self):
        request = factory.get("/", {}, format="json")
        response = self.preset_viewset(request)

        # Unauthenticated request, no permissions.
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 0)

        # Set permissions to the presets.
        self.preset1.set_permission(Permission.VIEW, self.anonymous)
        self.preset1.set_permission(Permission.OWNER, self.contributor)
        self.preset2.set_permission(Permission.OWNER, self.contributor)

        response = self.preset_viewset(request)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 1)
        self.assertEqual(response.data[0]["name"], "Preset 1")

        # Permission for anonymous user to see both presets. Presets should be ordered
        # by their ids.
        force_authenticate(request, self.contributor)
        response = self.preset_viewset(request)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 2)
        self.assertEqual(response.data[0]["name"], "Preset 1")
        self.assertEqual(response.data[1]["name"], "Preset 2")

        # Filter by name
        request = factory.get("/", {"name": "Preset 1"}, format="json")
        force_authenticate(request, self.contributor)
        response = self.preset_viewset(request)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 1)
        self.assertEqual(response.data[0]["name"], "Preset 1")

        request = factory.get("/", {"name__icontains": "ReSEt 2"}, format="json")
        force_authenticate(request, self.contributor)
        response = self.preset_viewset(request)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 1)
        self.assertEqual(response.data[0]["name"], "Preset 2")

    def test_preset_fields(self):
        self.preset1.set_permission(Permission.OWNER, self.contributor)
        self.preset2.set_permission(Permission.OWNER, self.contributor)

        request = factory.get("/", {}, format="json")
        force_authenticate(request, self.contributor)
        response = self.preset_viewset(request)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 2)
        self.assertEqual(response.data[0]["name"], "Preset 1")
        self.assertEqual(response.data[1]["name"], "Preset 2")
        self.assertCountEqual(
            [self.annotation_field1.id, self.annotation_field2.id],
            response.data[0]["fields"],
        )
        self.assertCountEqual([self.annotation_field2.id], response.data[1]["fields"])

    def test_annotation_field(self):
        """Test the annotation field endpoint."""

        # No authentication is necessary to access the annotation field endpoint.
        request = factory.get("/", {}, format="json")
        response = self.annotationfield_viewset(request)
        self.assertEqual(len(response.data), 2)
        expected = AnnotationFieldSerializer(
            [self.annotation_field2, self.annotation_field1], many=True
        ).data
        self.assertEqual(response.data, expected)

        # Filter by id.
        request = factory.get("/", {"id": self.annotation_field1.pk}, format="json")
        response = self.annotationfield_viewset(request)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 1)
        self.assertEqual(response.data[0]["name"], self.annotation_field1.name)

        # Filter by required.
        request = factory.get("/", {"required": False}, format="json")
        response = self.annotationfield_viewset(request)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 2)

        self.annotation_field1.required = True
        self.annotation_field1.save()

        request = factory.get("/", {"required": True}, format="json")
        response = self.annotationfield_viewset(request)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 1)
        self.assertEqual(response.data[0]["name"], "field1")

        # Filter by collection.
        request = factory.get("/", {"collection": self.collection1.id}, format="json")
        force_authenticate(request, self.contributor)
        response = self.annotationfield_viewset(request)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 1)
        self.assertEqual(response.data[0]["name"], "field1")

        request = factory.get(
            "/",
            {"collection__name": f"{self.collection1.name}"},
            format="json",
        )
        force_authenticate(request, self.contributor)
        response = self.annotationfield_viewset(request)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 1)
        self.assertEqual(response.data[0]["name"], "field1")

        request = factory.get(
            "/",
            {
                "collection__name__in": f"{self.collection1.name},{self.collection2.name}"
            },
            format="json",
        )
        force_authenticate(request, self.contributor)
        response = self.annotationfield_viewset(request)

        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 2)
        self.assertEqual(response.data[0]["name"], "field2")
        self.assertEqual(response.data[1]["name"], "field1")

        # Only collection 1 has permissions.
        self.collection2.set_permission(Permission.NONE, self.contributor)
        request = factory.get(
            "/",
            {
                "collection__name__in": f"{self.collection1.name},{self.collection2.name}"
            },
            format="json",
        )
        force_authenticate(request, self.contributor)
        response = self.annotationfield_viewset(request)

        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 1)
        self.assertEqual(response.data[0]["name"], "field1")

        # No permission on collection 2.
        request = factory.get(
            "/",
            {"collection": f"{self.collection2.pk}"},
            format="json",
        )
        force_authenticate(request, self.contributor)
        response = self.annotationfield_viewset(request)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 0)

        self.collection2.set_permission(Permission.VIEW, self.contributor)
        request = factory.get(
            "/",
            {"collection__slug": self.collection1.slug},
            format="json",
        )
        force_authenticate(request, self.contributor)
        response = self.annotationfield_viewset(request)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 1)
        self.assertEqual(response.data[0]["name"], "field1")

        # When collections filter with no match is given expect empty results.
        request = factory.get(
            "/",
            {"collection__slug": "nonexisting-slug"},
            format="json",
        )
        force_authenticate(request, self.contributor)
        response = self.annotationfield_viewset(request)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 0)

        self.collection1.set_permission(Permission.NONE, self.contributor)
        force_authenticate(request, self.contributor)
        response = self.annotationfield_viewset(request)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 0)
        self.collection1.set_permission(Permission.VIEW, self.contributor)

        # Filter by name and label.
        request = factory.get("/", {"name": "field1"}, format="json")
        response = self.annotationfield_viewset(request)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 1)
        self.assertEqual(response.data[0]["name"], "field1")

        request = factory.get("/", {"name__icontains": "Ld1"}, format="json")
        response = self.annotationfield_viewset(request)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 1)
        self.assertEqual(response.data[0]["name"], "field1")

        request = factory.get("/", {"label": "Annotation field 1"}, format="json")
        response = self.annotationfield_viewset(request)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 1)
        self.assertEqual(response.data[0]["name"], "field1")

        request = factory.get("/", {"label__icontains": "fiELd 1"}, format="json")
        response = self.annotationfield_viewset(request)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 1)
        self.assertEqual(response.data[0]["name"], "field1")

        # Check sort ordering.
        # Add another field to annotation group 1.
        # Check that order changes with respect to group and the field sort order.
        self.annotation_group1.sort_order = self.annotation_group2.sort_order - 1
        self.annotation_group1.save()

        field: AnnotationField = AnnotationField.objects.create(
            name="field1_2",
            label="Annotation field 1_2",
            sort_order=self.annotation_field1.sort_order + 1,
            group=self.annotation_group1,
            type="INTEGER",
        )
        request = factory.get("/", {}, format="json")
        response = self.annotationfield_viewset(request)
        self.assertEqual(len(response.data), 3)
        self.assertEqual(response.data[0]["name"], "field1")
        self.assertEqual(response.data[0]["label"], "Annotation field 1")
        self.assertEqual(response.data[1]["name"], "field1_2")
        self.assertEqual(response.data[1]["label"], "Annotation field 1_2")
        self.assertEqual(response.data[2]["name"], "field2")
        self.assertEqual(response.data[2]["label"], "Annotation field 2")

        # Change the field sort order within the group.
        field.sort_order = self.annotation_field1.sort_order - 1
        field.save()
        response = self.annotationfield_viewset(request)
        self.assertEqual(len(response.data), 3)
        self.assertEqual(response.data[1]["name"], "field1")
        self.assertEqual(response.data[1]["label"], "Annotation field 1")
        self.assertEqual(response.data[0]["name"], "field1_2")
        self.assertEqual(response.data[0]["label"], "Annotation field 1_2")
        self.assertEqual(response.data[2]["name"], "field2")
        self.assertEqual(response.data[2]["label"], "Annotation field 2")

        # Change the groups sort order.
        self.annotation_group1.sort_order = self.annotation_group2.sort_order + 1
        self.annotation_group1.save()
        field.save()
        response = self.annotationfield_viewset(request)
        self.assertEqual(len(response.data), 3)
        self.assertEqual(response.data[2]["name"], "field1")
        self.assertEqual(response.data[2]["label"], "Annotation field 1")
        self.assertEqual(response.data[1]["name"], "field1_2")
        self.assertEqual(response.data[1]["label"], "Annotation field 1_2")
        self.assertEqual(response.data[0]["name"], "field2")
        self.assertEqual(response.data[0]["label"], "Annotation field 2")

    def test_set_to_collection(self):
        """Set annotation fields to collection."""
        self.collection1.annotation_fields.clear()
        self.collection2.annotation_fields.clear()

        # Use APIClient for testing. Otherwise, the custom serializer on the
        # set_annotation_fields method will not be used.
        client = APIClient()
        path = reverse(
            "resolwe-api:collection-set-annotation-fields", args=[self.collection1.pk]
        )
        client.force_authenticate(self.contributor)
        values = {
            "annotation_fields": [
                {"id": self.annotation_field1.pk},
                {"id": self.annotation_field2.pk},
            ],
        }
        response = client.post(path, values, format="json")
        self.assertEqual(response.status_code, status.HTTP_204_NO_CONTENT)
        self.assertCountEqual(
            self.collection1.annotation_fields.values_list("pk", flat=True),
            [self.annotation_field1.pk, self.annotation_field2.pk],
        )
        self.assertCountEqual(
            self.collection2.annotation_fields.values_list("pk", flat=True), []
        )

        # Set only one.
        values = {
            "annotation_fields": [{"id": self.annotation_field1.pk}],
        }
        response = client.post(path, values, format="json")
        self.assertEqual(response.status_code, status.HTTP_204_NO_CONTENT)
        self.assertCountEqual(
            self.collection1.annotation_fields.values_list("pk", flat=True),
            [self.annotation_field1.pk],
        )
        self.assertCountEqual(
            self.collection2.annotation_fields.values_list("pk", flat=True), []
        )

        # No permission to edit.
        client.logout()
        values = {
            "annotation_fields": [
                {"id": self.annotation_field1.id},
                {"id": self.annotation_field2.id},
            ],
        }
        response = client.post(path, values, format="json")
        self.assertContains(
            response,
            "No Collection matches the given query.",
            status_code=status.HTTP_404_NOT_FOUND,
        )

    def test_required_fields(self):
        """Test required fields are added to the collection."""
        collection = Collection.objects.create(
            name="Test collection", contributor=self.contributor
        )
        self.assertCountEqual(collection.annotation_fields.all(), [])
        self.annotation_field1.required = True
        self.annotation_field1.save()
        collection = Collection.objects.create(
            name="Test collection", contributor=self.contributor
        )
        self.assertCountEqual(
            collection.annotation_fields.all(), [self.annotation_field1]
        )

    def test_list_filter_values(self):
        request = factory.get("/", {}, format="json")

        # Unauthenticated request without permissions.
        request = factory.get("/", {"entity": self.entity1.pk}, format="json")
        response = self.annotationvalue_viewset(request)
        self.assertTrue(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 0)

        # Unauthenticated request with permissions.
        self.collection1.set_permission(Permission.VIEW, self.anonymous)

        request = factory.get("/", {"entity": self.entity1.pk}, format="json")
        response = self.annotationvalue_viewset(request)
        self.assertTrue(response.status_code, status.HTTP_200_OK)
        self.assertTrue(len(response.data), 1)
        self.assertTrue(response.data[0]["id"], self.annotation_value1.pk)
        self.assertTrue(response.data[0]["field"], self.annotation_field1.pk)
        self.assertTrue(response.data[0]["value"], "string")
        self.assertTrue(response.data[0]["label"], "label string")
        self.collection1.set_permission(Permission.NONE, self.anonymous)

        # Authenticated request.
        request = factory.get("/", {"entity": self.entity1.pk}, format="json")
        force_authenticate(request, self.contributor)
        response = self.annotationvalue_viewset(request)
        self.assertTrue(response.status_code, status.HTTP_200_OK)
        self.assertTrue(len(response.data), 1)
        self.assertTrue(response.data[0]["id"], self.annotation_value1.pk)
        self.assertTrue(response.data[0]["field"], self.annotation_field1.pk)
        self.assertTrue(response.data[0]["value"], "string")
        self.assertTrue(response.data[0]["label"], "label string")

        # Test delete markers are handled properly.
        self.annotation_value1.deleted = True
        self.annotation_value1.save()
        request = factory.get("/", {"entity": self.entity1.pk}, format="json")
        force_authenticate(request, self.contributor)
        response = self.annotationvalue_viewset(request)
        self.assertTrue(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 0)
        self.annotation_value1.deleted = False
        self.annotation_value1.save()

        # Another authenticated request.
        self.annotation_value2.entity = self.entity1
        self.annotation_value2.save()
        request = factory.get("/", {"entity__in": [self.entity1.pk]}, format="json")
        force_authenticate(request, self.contributor)
        response = self.annotationvalue_viewset(request)
        self.assertTrue(response.status_code, status.HTTP_200_OK)
        self.assertTrue(len(response.data), 2)
        # Ordering should be first by group, then field.
        self.assertEqual(response.data[0]["id"], self.annotation_value2.pk)
        self.assertEqual(response.data[1]["id"], self.annotation_value1.pk)

        # Change group ordering and test responses.
        self.annotation_group2.sort_order = self.annotation_group1.sort_order + 1
        self.annotation_group2.save()
        request = factory.get("/", {"entity__in": [self.entity1.pk]}, format="json")
        force_authenticate(request, self.contributor)
        response = self.annotationvalue_viewset(request)
        self.assertTrue(response.status_code, status.HTTP_200_OK)
        self.assertTrue(len(response.data), 2)
        # Ordering should be first by group, then field.
        self.assertEqual(response.data[0]["id"], self.annotation_value1.pk)
        self.assertEqual(response.data[1]["id"], self.annotation_value2.pk)

        # On equal group ordering field ordering must be used.
        self.annotation_group2.sort_order = self.annotation_group1.sort_order
        self.annotation_group2.save()
        request = factory.get("/", {"entity__in": [self.entity1.pk]}, format="json")
        force_authenticate(request, self.contributor)
        response = self.annotationvalue_viewset(request)
        self.assertTrue(response.status_code, status.HTTP_200_OK)
        self.assertTrue(len(response.data), 2)
        # Ordering should be first by group, then field.
        self.assertEqual(response.data[0]["id"], self.annotation_value2.pk)
        self.assertEqual(response.data[1]["id"], self.annotation_value1.pk)

        # Reverse field ordering.
        self.annotation_field2.sort_order = self.annotation_field1.sort_order + 1
        self.annotation_field2.save()

        request = factory.get("/", {"entity__in": [self.entity1.pk]}, format="json")
        force_authenticate(request, self.contributor)
        response = self.annotationvalue_viewset(request)
        self.assertTrue(response.status_code, status.HTTP_200_OK)
        self.assertTrue(len(response.data), 2)
        # Ordering should be first by group, then field.
        self.assertEqual(response.data[0]["id"], self.annotation_value1.pk)
        self.assertEqual(response.data[1]["id"], self.annotation_value2.pk)

        # Filter by field_name
        request = factory.get(
            "/",
            {"entity": self.entity1.pk, "field__name": "field1"},
            format="json",
        )
        force_authenticate(request, self.contributor)
        response = self.annotationvalue_viewset(request)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 1)
        self.assertTrue(response.data[0]["id"], self.annotation_value1.pk)

        # Filter by value/label.
        request = factory.get(
            "/",
            {"entity": self.entity1.pk, "label": "label"},
            format="json",
        )
        force_authenticate(request, self.contributor)
        response = self.annotationvalue_viewset(request)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 1)
        self.assertTrue(response.data[0]["id"], self.annotation_value1.pk)

        request = factory.get(
            "/",
            {"entity": self.entity1.pk, "label": "string"},
            format="json",
        )
        force_authenticate(request, self.contributor)
        response = self.annotationvalue_viewset(request)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 1)
        self.assertTrue(response.data[0]["id"], self.annotation_value1.pk)

        # Filter by field_label
        request = factory.get(
            "/",
            {"entity__in": [self.entity1.pk], "field__label__icontains": "FiEld 1"},
            format="json",
        )
        force_authenticate(request, self.contributor)
        response = self.annotationvalue_viewset(request)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 1)
        self.assertTrue(response.data[0]["id"], self.annotation_value1.pk)

    def test_empty_vocabulary(self):
        """Test empty vocabulary.

        This is not strictly a viewset test but it fits best here.
        """
        # Setting vocabulary to empty on field with existing values must raise exception.
        self.annotation_field1.vocabulary = {}
        with self.assertRaisesMessage(
            ValidationError,
            str(["The value 'string' is not valid for the field group1.field1."]),
        ):
            self.annotation_field1.save()
        self.annotation_field1.refresh_from_db()
        self.assertIsNotNone(self.annotation_field1.vocabulary)

        # Disable vocabulary by setting vocabulary to None.
        # First check that incorrect entries are not allowed and disable the vocabulary.
        # The labels must be recomputed and any entry must be allowed.
        with self.assertRaisesMessage(
            ValidationError,
            str(["The value 'non_existing' is not valid for the field group1.field1."]),
        ):
            AnnotationValue.objects.create(
                entity=self.entity1, field=self.annotation_field1, value="non_existing"
            )
        self.annotation_value1.refresh_from_db()
        self.assertEqual(self.annotation_value1._value["label"], "label string")
        self.annotation_field1.vocabulary = None
        self.annotation_field1.save()
        self.annotation_value1.refresh_from_db()
        # Labels must be recomputed to the original value.
        self.assertEqual(self.annotation_value1._value["label"], "string")
        self.entity1.annotations.all().delete()
        AnnotationValue.objects.create(
            entity=self.entity1,
            field=self.annotation_field1,
            value="non_existing",
            contributor=self.contributor,
        )

    def test_set_values_by_path(self):
        def has_value(entity, field_id, value):
            self.assertEqual(
                value, entity.annotations.filter(field_id=field_id).get().value
            )

        # Remove vocabulary to simplify testing.
        self.annotation_field1.vocabulary = None
        self.annotation_field1.save()
        viewset = EntityViewSet.as_view(actions={"post": "set_annotations"})
        request = factory.post("/", {}, format="json")

        # Unauthenticated request, no permissions.
        response: Response = viewset(request, pk=self.entity1.pk)
        self.assertEqual(response.status_code, status.HTTP_404_NOT_FOUND)

        # Request without required parameter.
        request = factory.post("/", [{}], format="json")
        force_authenticate(request, self.contributor)
        response = viewset(request, pk=self.entity1.pk)
        self.assertEqual(response.status_code, status.HTTP_400_BAD_REQUEST)
        self.assertDictEqual(
            response.data[0],
            {
                "field_path": ["This field is required."],
                "value": ["This field is required."],
            },
        )

        annotations = [
            {
                "field_path": str(self.annotation_field1),
                "value": "new value",
                "contributor": self.contributor.pk,
            },
            {
                "field_path": str(self.annotation_field2),
                "value": -1,
                "contributor": self.contributor.pk,
            },
        ]

        # Valid request without regex validation.
        request = factory.post("/", annotations, format="json")
        force_authenticate(request, self.contributor)
        response = viewset(request, pk=self.entity1.pk)

        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(self.entity1.annotations.count(), 2)
        has_value(self.entity1, self.annotation_field1.pk, "new value")
        has_value(self.entity1, self.annotation_field2.pk, -1)

        annotations = [
            {"field_path": str(self.annotation_field1), "value": None},
            {"field_path": str(self.annotation_field2), "value": 2},
        ]

        # Valid request without regex validation, delete annotation.
        request = factory.post("/", annotations, format="json")
        force_authenticate(request, self.contributor)
        response = viewset(request, pk=self.entity1.pk)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(self.entity1.annotations.count(), 1)
        has_value(self.entity1, self.annotation_field2.pk, 2)

        # Re-create deleted annotation value.
        self.annotation_value1 = AnnotationValue.objects.create(
            entity=self.entity1,
            field=self.annotation_field1,
            value="new value",
            contributor=self.contributor,
        )

        # Wrong type.
        annotations = [{"field_path": str(self.annotation_field1), "value": 10}]
        request = factory.post("/", annotations, format="json")
        force_authenticate(request, self.contributor)
        response = viewset(request, pk=self.entity1.pk)
        self.assertEqual(response.status_code, status.HTTP_400_BAD_REQUEST)
        self.assertEqual(len(response.data), 1)
        self.assertEqual(
            response.data,
            {"error": ["The value '10' is not of the expected type 'str'."]},
        )

        has_value(self.entity1, self.annotation_field1.pk, "new value")
        has_value(self.entity1, self.annotation_field2.pk, 2)

        # Wrong regex.
        self.annotation_field1.validator_regex = "b+"
        self.annotation_field1.save()
        annotations = [{"field_path": str(self.annotation_field1), "value": "aaa"}]
        request = factory.post("/", annotations, format="json")
        force_authenticate(request, self.contributor)
        response = viewset(request, pk=self.entity1.pk)
        self.assertEqual(response.status_code, status.HTTP_400_BAD_REQUEST)
        self.assertEqual(len(response.data), 1)
        self.assertEqual(
            response.data,
            {
                "error": [
                    f"The value 'aaa' for the field '{self.annotation_field1.pk}' does not match the regex 'b+'."
                ],
            },
        )
        has_value(self.entity1, self.annotation_field1.pk, "new value")
        has_value(self.entity1, self.annotation_field2.pk, 2)

        # Wrong regex and type.
        annotations = [{"field_path": str(self.annotation_field1), "value": 10}]
        request = factory.post("/", annotations, format="json")
        force_authenticate(request, self.contributor)
        response = viewset(request, pk=self.entity1.pk)
        self.assertEqual(response.status_code, status.HTTP_400_BAD_REQUEST)
        self.assertCountEqual(
            response.data["error"],
            [
                f"The value '10' for the field '{self.annotation_field1.pk}' does not match the regex 'b+'.",
                "The value '10' is not of the expected type 'str'.",
            ],
        )
        has_value(self.entity1, self.annotation_field1.pk, "new value")
        has_value(self.entity1, self.annotation_field2.pk, 2)

        # Multiple fields validation error.
        annotations = [
            {"field_path": str(self.annotation_field1), "value": 10},
            {"field_path": str(self.annotation_field2), "value": "string"},
        ]
        request = factory.post("/", annotations, format="json")
        force_authenticate(request, self.contributor)
        response = viewset(request, pk=self.entity1.pk)
        self.assertEqual(response.status_code, status.HTTP_400_BAD_REQUEST)
        # Only the first error is returned, since save is stopped on the first error.
        self.assertCountEqual(
            response.data["error"],
            [
                "The value '10' is not of the expected type 'str'.",
                f"The value '10' for the field '{self.annotation_field1.pk}' does not match the regex 'b+'.",
            ],
        )
        has_value(self.entity1, self.annotation_field1.pk, "new value")
        has_value(self.entity1, self.annotation_field2.pk, 2)

        # Regular request with regex validation.
        annotations = [{"field_path": str(self.annotation_field1), "value": "bbb"}]
        request = factory.post("/", annotations, format="json")
        force_authenticate(request, self.contributor)
        response = viewset(request, pk=self.entity1.pk)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.annotation_value1.refresh_from_db()
        self.assertEqual(self.annotation_value1.value, "new value")
        has_value(self.entity1, self.annotation_field1.pk, "bbb")
        has_value(self.entity1, self.annotation_field2.pk, 2)
        has_value(self.entity1, self.annotation_field2.pk, 2)

        # Non-existing field.
        annotations = [{"field_path": "non.existing", "value": "bbb"}]
        request = factory.post("/", annotations, format="json")
        force_authenticate(request, self.contributor)
        response = viewset(request, pk=self.entity1.pk)
        self.assertContains(
            response, "Field 'non.existing' does not exist.", status_code=400
        )

        # Invalid field name.
        annotations = [{"field_path": "wei.rd.field", "value": "bbb"}]
        request = factory.post("/", annotations, format="json")
        force_authenticate(request, self.contributor)
        response = viewset(request, pk=self.entity1.pk)
        self.assertContains(response, "Invalid path 'wei.rd.field'.", status_code=400)

        # Check the entire history of the annotation value1.
        # "string" -> new value -> deleted -> new value -> bbb
        expected = [
            {"value": "string", "label": "string"},
            {"value": "new value", "label": "new value"},
            {"value": "new value", "label": "new value"},
            {"value": "bbb", "label": "bbb"},
        ]
        self.assertEqual(
            expected,
            list(
                AnnotationValue.all_objects.filter(
                    entity=self.annotation_value1.entity,
                    field=self.annotation_value1.field,
                ).values_list("_value", flat=True)
            ),
        )
