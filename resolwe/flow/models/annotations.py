"""Resolwe annotations model."""

import abc
import datetime
import json
import operator
import re
from collections import defaultdict
from enum import Enum
from functools import reduce
from itertools import batched
from typing import (
    TYPE_CHECKING,
    Any,
    Iterable,
    List,
    Mapping,
    MutableSequence,
    Optional,
    Self,
    Sequence,
    Type,
    TypedDict,
)

from django.core.exceptions import ValidationError
from django.db import connection, models, transaction
from django.utils.text import slugify

from resolwe.auditlog.auditmanager import AccessType, AuditManager
from resolwe.flow.models.base import (
    MAX_SLUG_LENGTH,
    BaseManager,
    BaseModel,
    ResolweSlugField,
)
from resolwe.flow.models.fields import MAX_SLUG_SEQUENCE_DIGITS, VersionField
from resolwe.permissions.models import (
    PermissionInterface,
    PermissionObject,
    PermissionQuerySet,
)

if TYPE_CHECKING:
    from resolwe.flow.models import Collection, Entity

from .base import VERSION_NUMBER_BITS, AuditModel

VALIDATOR_LENGTH = 128
NAME_LENGTH = 128
LABEL_LENGTH = 128
DESCRIPTION_LENGTH = 256


class AnnotationType(Enum):
    """Supported annotation types."""

    DATE = "DATE"
    DECIMAL = "DECIMAL"
    INTEGER = "INTEGER"
    STRING = "STRING"


class AnnotationValueValidator:
    """Class that validates the annotation value.

    It uses plugins (classes) to validate the annotation of the given type.
    """

    def __init__(self):
        """Initialize."""
        self._validators: Mapping[
            AnnotationType, MutableSequence["AnnotationFieldBaseValidator"]
        ] = defaultdict(list)

    def _add_validator(self, validator: "AnnotationFieldBaseValidator"):
        """Add the given validator."""
        for field_type in validator.annotation_field_types:
            self._validators[field_type].append(validator)

    def validate(
        self, annotation_value: "AnnotationValue", raise_exception: bool = False
    ) -> Sequence[ValidationError]:
        """Validate the given AnnotationValue object.

        All validation errors are grouped together.

        :raises ValidationError: if annotation fails and raise_exception is True. The
            actual errors are nested inside outer ValidationError.
        """
        errors = []
        validators = self._validators[annotation_value.field.annotation_type]
        for validator in validators:
            try:
                validator.validate(annotation_value.value, annotation_value.field)
            except ValidationError as error:
                errors.append(error)
        if errors and raise_exception:
            raise ValidationError(errors)
        return errors


annotation_value_validator = AnnotationValueValidator()


class AnnotationFieldBaseValidator(metaclass=abc.ABCMeta):
    """Base class for annotation class validation."""

    annotation_field_types: Iterable[AnnotationType]

    @classmethod
    def __init_subclass__(cls: Type["AnnotationFieldBaseValidator"], **kwargs):
        """Register instance of the class with the validator."""
        super().__init_subclass__(**kwargs)
        annotation_value_validator._add_validator(cls())

    def validate(self, value: Any, annotation_field: "AnnotationField"):
        """Validate the value.

        :raises ValidatiorError: on validation failure.
        """
        raise NotImplementedError("Subclass should implement the 'validate' method.")


class AnnotationFieldStringValidator(AnnotationFieldBaseValidator):
    """Validates the string field."""

    annotation_field_types = (AnnotationType.STRING,)

    def validate(self, value: Any, annotation_field: "AnnotationField"):
        """Validate value to be of type str."""
        if not isinstance(value, str):
            raise ValidationError(
                f"The value '{value}' is not of the expected type 'str'."
            )


class AnnotationFieldIntegerValidator(AnnotationFieldBaseValidator):
    """Validates the integer field."""

    annotation_field_types = (AnnotationType.INTEGER,)

    def validate(self, value: Any, annotation_field: "AnnotationField"):
        """Validate value to be of type int."""
        if not isinstance(value, int):
            raise ValidationError(
                f"The value '{value}' is not of the expected type 'int'."
            )


class AnnotationFieldDecimalValidator(AnnotationFieldBaseValidator):
    """Validates the decimal field."""

    annotation_field_types = (AnnotationType.DECIMAL,)

    def validate(self, value: Any, annotation_field: "AnnotationField"):
        """Validate value to be of type int or float."""
        if not isinstance(value, (int, float)):
            raise ValidationError(
                f"The value '{value}' is not of the expected types 'int' or 'float'."
            )


class AnnotationFieldDateValidator(AnnotationFieldBaseValidator):
    """Validates the date field."""

    annotation_field_types = (AnnotationType.DATE,)

    def validate(self, value: Any, annotation_field: "AnnotationField"):
        """Validate value represents a date in the format YYYY-MM-DD.

        The month and day part can contain a single character.
        """
        if not isinstance(value, str):
            raise ValidationError(
                f"The value '{value}' is not of the expected type 'str'."
            )
        try:
            datetime.datetime.strptime(value, "%Y-%m-%d")
        except ValueError:
            raise ValidationError(
                f"Value {value} has incorrect format, use YYYY-MM-DD."
            )


class AnnotationFieldRegexValidator(AnnotationFieldBaseValidator):
    """Validates regex for the annotation value."""

    annotation_field_types = (
        AnnotationType.INTEGER,
        AnnotationType.DATE,
        AnnotationType.DECIMAL,
        AnnotationType.STRING,
    )

    def validate(self, value: Any, annotation_field: "AnnotationField"):
        """Validate that the value matches regex defined on the field.

        The value is converted to string before matching.
        """
        # Validate the regex.
        if annotation_field.validator_regex is not None:
            regex = annotation_field.validator_regex
            value = str(value)
            if re.search(regex, value) is None:
                raise ValidationError(
                    f"The value '{value}' for the field '{annotation_field.pk}' does "
                    f"not match the regex '{regex}'."
                )


class AnnotationFieldVocabularyValidator(AnnotationFieldBaseValidator):
    """Validates that the value matches vocabulary."""

    annotation_field_types = (
        AnnotationType.INTEGER,
        AnnotationType.DATE,
        AnnotationType.DECIMAL,
        AnnotationType.STRING,
    )

    def validate(self, value: Any, annotation_field: "AnnotationField"):
        """Validate that the value matches vocabulary on the field."""
        if (
            annotation_field.vocabulary is not None
            and value not in annotation_field.vocabulary
        ):
            raise ValidationError(
                f"The value '{value}' is not valid for the field {annotation_field}."
            )


class AbstractAnnotationGroup(models.Model):
    """Abstract base class for annotation groups."""

    #: the name of the annotation group
    name = models.CharField(max_length=NAME_LENGTH)

    #: the label of the annotation group
    label = models.CharField(max_length=LABEL_LENGTH)

    #: the sorting order among annotation groups
    sort_order = models.PositiveSmallIntegerField()

    class Meta:
        """Make this class abstract."""

        abstract = True


class AnnotationGroup(AbstractAnnotationGroup):
    """Group of annotation fields."""

    class Meta:
        """Set the default ordering."""

        ordering = ["sort_order"]

    def __str__(self) -> str:
        """Return user-friendly string representation."""
        return f"{self.name}"


class AnnotationFieldManager(
    BaseManager["AnnotationField", models.QuerySet["AnnotationField"]]
):
    """Annotation field manager.

    Return only the latest version of each field.
    """

    partition_fields = ["name", "group"]


class AbstractAnnotationField(models.Model):
    """Abstract base class for annotation fields."""

    partition_fields = ["name", "group_id"]
    version_field = "version"

    #: the name of the annotation fields
    name = models.CharField(max_length=NAME_LENGTH)

    #: user visible field name
    label = models.CharField(max_length=LABEL_LENGTH)

    #: user visible field description
    description = models.CharField(max_length=DESCRIPTION_LENGTH)

    #: the type of the annotation field
    type = models.CharField(max_length=16)

    #: the annotation group this field belongs to
    group = models.ForeignKey(
        AnnotationGroup, on_delete=models.CASCADE, related_name="fields"
    )

    #: the sorting order among annotation fields
    sort_order = models.PositiveSmallIntegerField()

    #: optional regular expression for validation
    validator_regex = models.CharField(
        max_length=VALIDATOR_LENGTH, null=True, blank=True
    )

    #: optional map of valid values to labels
    vocabulary = models.JSONField(null=True, blank=True)

    #: is this field required
    required = models.BooleanField(default=False)

    #: field version
    version = VersionField(number_bits=VERSION_NUMBER_BITS, default="0.0.0")

    class Meta:
        """Make this class abstract."""

        abstract = True

    def __init__(self, *args, **kwargs):
        """Store the saved vocabulary and type to compare them on save."""
        super().__init__(*args, **kwargs)
        # Reading a deferred field here would load it through a query that
        # creates another instance with deferred fields, without end. Its
        # snapshot is stored when it is loaded, and a value assigned without
        # loading differs from DEFERRED, so the save counts it as changed.
        deferred_fields = self.get_deferred_fields()
        self._original_vocabulary = (
            models.DEFERRED if "vocabulary" in deferred_fields else self.vocabulary
        )
        self._original_type = (
            models.DEFERRED if "type" in deferred_fields else self.type
        )

    def refresh_from_db(self, using=None, fields=None, from_queryset=None):
        """Reload the field and store the reloaded vocabulary and type as saved.

        The deferred loading of a field calls this method too.
        """
        # The reload consumes fields, which may be a one-shot iterator.
        if fields is not None:
            fields = frozenset(fields)
        super().refresh_from_db(using=using, fields=fields, from_queryset=from_queryset)
        # Without fields, the deferred fields are not reloaded.
        reloaded = (
            fields
            if fields is not None
            else {"vocabulary", "type"} - self.get_deferred_fields()
        )
        if "vocabulary" in reloaded:
            self._original_vocabulary = self.vocabulary
        if "type" in reloaded:
            self._original_type = self.type

    @staticmethod
    def add_to_collection(source: "Collection", destination: "Collection"):
        """Add fields from the source to the destination collection."""
        destination.annotation_fields.add(*source.annotation_fields.all())

    @property
    def annotation_type(self) -> AnnotationType:
        """Get the field type as enum."""
        return AnnotationType(self.type.upper())

    @staticmethod
    def group_field_from_path(path: str) -> List[str]:
        """Return the group and field name from path."""
        match = re.fullmatch(
            r"(?P<group>[a-zA-Z][\w ]+)\.(?P<field>[a-zA-Z][\w ]+)", path, re.ASCII
        )
        if match is None:
            raise ValidationError(f"Invalid path '{path}'.")
        return [match["group"], match["field"]]

    @property
    def path(self) -> str:
        """Return the path of the field."""
        return f"{self.group.name}.{self.name}"

    @classmethod
    def id_from_path(cls, path: str) -> Optional[int]:
        """Get the field id from the field path."""
        group_name, field_name = cls.group_field_from_path(path)
        return (
            cls.objects.filter(group__name=group_name, name=field_name)
            .values_list("id", flat=True)
            .first()
        )

    @classmethod
    def field_from_path(cls, path: str) -> "AnnotationField":
        """Get the field id from the field path.

        :raises ValidationError: when field does not exist.
        """
        group_name, field_name = cls.group_field_from_path(path)
        field = cls.objects.filter(group__name=group_name, name=field_name).first()
        if not field:
            raise ValidationError(f"Field '{path}' does not exist.")
        return field

    @classmethod
    def lock_for_values(cls, field_ids: Iterable[int]) -> dict[int, Self]:
        """Lock the given fields against changes and return them by id.

        A writer of annotation values calls this in its transaction before it
        touches any value, and validates and labels the values with the
        returned fields. The rows are locked ``FOR SHARE`` in the order of their
        ids, so writers do not block each other, while a change of a field
        waits for the writers of its values and the writers wait for it. A
        writer that waited gets the field as the change committed it. Locking
        the fields before the values keeps the lock order of the field save,
        which updates the field before it relabels the values. A transaction
        that changes several fields must change them in the order of their
        ids, or it can deadlock with a writer of their values.

        :raises ValidationError: when a field does not exist.
        """
        field_ids = sorted(set(field_ids))
        fields = {
            field.pk: field
            for field in cls._base_manager.raw(
                f"SELECT * FROM {cls._meta.db_table} WHERE id = ANY(%s) "
                "ORDER BY id FOR SHARE",
                [field_ids],
            )
        }
        if missing := set(field_ids) - fields.keys():
            raise ValidationError(f"Annotation fields {sorted(missing)} do not exist.")
        return fields

    @transaction.atomic
    def save(self, *args, update_fields=None, **kwargs):
        """Save the field and revalidate and relabel its values when needed.

        The values are validated when the saved vocabulary or type changes and
        relabelled when the saved vocabulary changes. A field left out of
        ``update_fields`` is not saved and does not count as changed. A rejected
        change is not saved.

        :raises ValidationError: when the vocabulary does not map values to labels
            or the annotation values are not valid for the changed field.
        """
        # The save consumes update_fields, which may be a one-shot iterator.
        if update_fields is not None:
            update_fields = frozenset(update_fields)
        super().save(*args, update_fields=update_fields, **kwargs)
        vocabulary_saved = update_fields is None or "vocabulary" in update_fields
        type_saved = update_fields is None or "type" in update_fields
        vocabulary_changed = (
            vocabulary_saved and self.vocabulary != self._original_vocabulary
        )
        type_changed = type_saved and self.type != self._original_type
        # The labels are looked up by value, and the relabel in SQL would match
        # the elements of a list vocabulary and write NULL values.
        if (
            vocabulary_saved
            and self.vocabulary is not None
            and not isinstance(self.vocabulary, dict)
        ):
            raise ValidationError(
                f"The vocabulary of the field {self.path} must map values to labels."
            )
        if vocabulary_changed or type_changed:
            self.revalidate_values()
        if vocabulary_changed:
            self._relabel_values()
        if vocabulary_saved:
            self._original_vocabulary = self.vocabulary
        if type_saved:
            self._original_type = self.type

    def _relabel_values(self):
        """Set the labels of the annotation values not marked deleted.

        One set-based statement updates only the values whose label changes, so
        its time grows linearly with the number of values; ``bulk_update`` would
        build an expression over every value. The values must be validated
        first: then every value is a key of the vocabulary, or there is no
        vocabulary and every value is its own label. Every condition is on the
        updated table, so PostgreSQL rechecks them on a row that a concurrent
        transaction changed while this one waited for its lock.
        """
        table = AnnotationValue._meta.db_table
        label = (
            "COALESCE(%(vocabulary)s::jsonb -> (_value ->> 'value'), _value -> 'value')"
        )
        with connection.cursor() as cursor:
            cursor.execute(
                f"""
                UPDATE {table}
                SET _value = jsonb_set(_value, '{{label}}', {label})
                WHERE field_id = %(field_id)s AND NOT deleted
                    AND _value -> 'label' IS DISTINCT FROM {label}
                """,
                {"vocabulary": json.dumps(self.vocabulary), "field_id": self.pk},
            )

    def revalidate_values(self):
        """Revalidate all annotation values.

        :raises ValidationError: when validation fails.
        """
        for annotation_value in self.values.iterator():
            annotation_value.validate()

    def label_by_value(self, label: str) -> str:
        """Get the value by label.

        When no value is found the label is returned.
        """
        if self.vocabulary is not None:
            for vocabulary_value, vocabulary_label in self.vocabulary.items():
                if label == vocabulary_label:
                    return vocabulary_value
        return label


class AnnotationField(AbstractAnnotationField):
    """Annotation field."""

    #: the latest version of the models
    objects = AnnotationFieldManager()

    #: all models
    all_objects = models.Manager()

    class Meta:
        """Set the constraints and the default ordering."""

        constraints = [
            # Accept only supported annotation types.
            models.constraints.CheckConstraint(
                check=models.Q(type__in=[e.value for e in AnnotationType]),
                name="annotation_type",
            ),
            models.constraints.UniqueConstraint(
                fields=["name", "group", "version"],
                name="uniquetogether_name_group_version",
            ),
        ]
        ordering = ["group__sort_order", "sort_order"]

    def __str__(self) -> str:
        """Return user-friendly string representation."""
        return f"{self.group.name}.{self.name}"


class AnnotationPreset(PermissionObject, BaseModel):
    """The named set of annotation fields.

    The presets have permissions.
    """

    #: the fields belonging to this preset
    fields = models.ManyToManyField(AnnotationField, related_name="presets")

    def __str__(self):
        """Return the string representation."""
        return self.name

    def can_set_permission(self) -> bool:
        """Return whether permissions can be set."""
        return True

    class Meta:
        """Override parent meta."""


class AddAnnotationDict(TypedDict):
    """The type of the dictionary for bulk adding annotations."""

    field: AnnotationField
    entity: "Entity"
    contributor: Any
    value: Any


class AnnotationValueManager(BaseManager["AnnotationValue", PermissionQuerySet]):
    """Annotation value manager.

    Return only the latest version of each field.
    """

    QuerySet = PermissionQuerySet
    enable_versioning = False

    def get_queryset(self):
        """Return only the values with delete marker not set."""
        return super().get_queryset().filter(deleted=False)

    @transaction.atomic
    def add_annotations(
        self, annotations: Iterable[AddAnnotationDict]
    ) -> list["AnnotationValue"]:
        """Bulk add annotations.

        A value that differs from the live value of its field on its entity
        replaces it, the value ``None`` deletes the live value, and a value equal
        to the live one changes nothing. When a field and entity pair is given
        more than once, the last value is used.

        The fields are locked first (see
        :meth:`AbstractAnnotationField.lock_for_values`), and the new values are
        validated and labelled with the locked fields, so a concurrent change of
        a field and the write of its values do not interleave.

        Each batch is written set-based. The live values are locked in the order
        of entity and field ids, so concurrent writers take the locks in the same
        order and wait for each other instead of deadlocking. A pair without a
        live value has no row to lock, so two writers that create its first value
        at the same time both create one. One UPDATE marks the replaced and
        deleted values, and one INSERT creates the new ones, except that new
        values whose generated slugs would collide are inserted in separate
        statements.

        :return: the created values, in the order of their first occurrence in
            ``annotations``.
        :raises ValidationError: when a new value does not pass validation.
        """

        def pairs_query(keys: Iterable[tuple[int, int]]) -> models.Q:
            """Return the query matching the given entity and field id pairs."""
            fields_by_entity = defaultdict(list)
            for entity_id, field_id in keys:
                fields_by_entity[entity_id].append(field_id)
            return reduce(
                operator.or_,
                (
                    models.Q(entity_id=entity_id, field_id__in=field_ids)
                    for entity_id, field_ids in fields_by_entity.items()
                ),
            )

        # Make method more general for use in classed derived from AnnotationValue.
        Model = self.model
        slug_field = Model._meta.get_field("slug")

        def slug_base(value: "AnnotationValue") -> str:
            """Return the generated slug of a new value without its sequence number.

            It must match the slug that ``ResolweSlugField.pre_save`` looks up.
            """
            slug = slugify(slug_field._get_populate_from_value(value))
            return slugify(slug[: slug_field.max_length - MAX_SLUG_SEQUENCE_DIGITS - 1])

        # The annotations are processed in batches to avoid creating too complex
        # queries. The BATCH_SIZE determines the size of the batch.
        BATCH_SIZE = 1000
        to_process = {
            (data["entity"].pk, data["field"].pk): data for data in annotations
        }
        FieldModel = Model._meta.get_field("field").related_model
        fields = FieldModel.lock_for_values(field_id for _, field_id in to_process)
        to_process = {
            key: {**data, "field": fields[key[1]]} for key, data in to_process.items()
        }
        # The slug of a new value contains the name of its field group.
        models.prefetch_related_objects(list(fields.values()), "group")
        created = {}
        for batch in batched(sorted(to_process), BATCH_SIZE):
            existing_values = {
                (value.entity_id, value.field_id): value
                for value in self.get_queryset()
                .filter(pairs_query(batch))
                .order_by("entity_id", "field_id", "pk")
                .select_for_update(no_key=True)
            }
            changed = []
            new_values = []
            for key in batch:
                data = to_process[key]
                existing_value = existing_values.get(key)
                # A delete is always written: the live value may have been
                # replaced by a concurrent writer while this one waited for the
                # lock, and then the query above does not return it.
                if data["value"] is None:
                    changed.append(key)
                elif existing_value is None or existing_value.value != data["value"]:
                    changed.append(key)
                    new_values.append(Model(**data))

            for value in new_values:
                annotation_value_validator.validate(value, raise_exception=True)
            # The UPDATE matches by field and entity, not by the locked rows, so it
            # also replaces a value that a concurrent writer committed while this
            # one waited for the lock above.
            if changed:
                self.get_queryset().filter(pairs_query(changed)).update(deleted=True)
            # The slug of each new value gets the first free sequence number in
            # the database, not among the other values of the same INSERT, so the
            # values whose slugs would collide are inserted one INSERT after
            # another.
            remaining = new_values
            while remaining:
                slugs = set()
                insert, deferred = [], []
                for value in remaining:
                    slug = slug_base(value)
                    (deferred if slug in slugs else insert).append(value)
                    slugs.add(slug)
                self.bulk_create(insert)
                remaining = deferred
            for value in new_values:
                AuditManager.register_access(Model, value.pk, AccessType.CREATE)
                created[(value.entity_id, value.field_id)] = value

        return [created[key] for key in to_process if key in created]


def _slug_for_annotation_value(instance: "AnnotationValue") -> str:
    """Generate the slug for the annotation value."""
    return f"{instance.entity.slug}-{instance.field.group.name}-{instance.field.name}"


class AbstractAnnotationValue(BaseModel):
    """Abstract base class for annotation values."""

    partition_fields = ["field", "entity"]
    version_field = "created"

    #: URL slug
    slug = ResolweSlugField(
        populate_from=_slug_for_annotation_value,
        unique_with="version",
        max_length=MAX_SLUG_LENGTH,
    )

    #: the entity this field belongs to
    entity: "Entity" = models.ForeignKey(
        "Entity", related_name="annotations", on_delete=models.CASCADE
    )  # type: ignore

    #: the field this field belongs to
    field = models.ForeignKey(
        AnnotationField, related_name="values", on_delete=models.PROTECT
    )

    #: the delete marker
    deleted = models.BooleanField(default=False)

    #: value is stored under key 'value' in the json field to simplify lookups
    #: the value None is used as delete marker
    _value: Any = models.JSONField(default=dict, null=True)

    class Meta:
        """Make this class abstract."""

        abstract = True

    def __init__(self, *args, **kwargs):
        """Allow us to set the 'value' in the constructor.

        This is a little tricky, as value can be passed in args or kwargs. We only
        intercept the value when given as kwarg, since args are used by Django when
        constructing class from database value.
        """
        if "value" in kwargs:
            kwargs["_value"] = {"value": kwargs.pop("value")}
        super().__init__(*args, **kwargs)
        if "label" not in self._value:
            self.recompute_label()

    @property
    def delete_marker(self) -> bool:
        """Return True if this value represents a delete marker."""
        return self.deleted

    @property
    def value(self) -> str | int | float | datetime.date:
        """Get the actual value or None if object is delete marker."""
        return self._value["value"]

    @value.setter
    def value(self, value: str | int | float | datetime.date):
        """Set the value.

        The label is recomputed when the value is set.
        """
        self._value["value"] = value
        self.recompute_label()

    @property
    def _computed_label(self) -> Any:
        """Return computed label from value.

        :raises KeyError: when the value is not in the vocabulary.
        """
        if self.field.vocabulary is None:
            return self.value
        else:
            # Always return a value even if it is not in the vocabulary. The validation
            # step will take care of the wrong values.
            return self.field.vocabulary.get(self.value, self.value)

    @property
    def label(self) -> Any:
        """Return the cached label."""
        return self._value["label"]

    def validate(self):
        """Validate the given value.

        The validation is always done in full, all errors are gathered and sent
        in the response.

        :raises ValidationError: when the validation fails.
        """
        if not self.delete_marker:
            annotation_value_validator.validate(self, raise_exception=True)

    @transaction.atomic
    def save(self, *args, **kwargs):
        """Save the annotation value after validation has passed.

        The field is locked before any value (see
        :meth:`AbstractAnnotationField.lock_for_values`), and the value is
        validated and labelled with the locked field.
        """
        FieldModel = type(self)._meta.get_field("field").related_model
        self.field = FieldModel.lock_for_values([self.field_id])[self.field_id]
        # Set deleted on other instances with the same field and entity.
        if self._state.adding:
            type(self).all_objects.filter(
                field=self.field, entity=self.entity, deleted=False
            ).update(deleted=True)

        if not self.delete_marker:
            annotation_value_validator.validate(self, raise_exception=True)
            # The label computed earlier may come from a vocabulary that a
            # concurrent change replaced.
            self.recompute_label()
        super().save(*args, **kwargs)

    def recompute_label(self):
        """Recompute label from value and set it to the model instance."""
        self._value["label"] = self._computed_label

    @staticmethod
    def from_path(entity_id: int, path: str) -> Optional["AnnotationValue"]:
        """Get the annotation value from the path."""
        field_id = AnnotationField.id_from_path(path)
        return AnnotationValue.objects.filter(
            entity_id=entity_id, field_id=field_id
        ).first()

    @classmethod
    def permission_proxy(cls) -> str:
        """Return the permission group path."""
        return "entity"

    def in_container(self) -> bool:
        """Return if object lies in a container."""
        return True


class AnnotationValue(AbstractAnnotationValue, PermissionInterface, AuditModel):
    """The value of the annotation."""

    #: the latest version of the models
    objects = AnnotationValueManager()  # type: ignore

    #: all models
    all_objects: models.Manager["AnnotationValue"] = PermissionQuerySet.as_manager()

    class Meta:
        """Set the unique constraints."""

        constraints = [
            models.constraints.UniqueConstraint(
                fields=["entity", "field", "created"],
                name="uniquetogether_entity_field_created",
            ),
        ]
        ordering = ["field__group__sort_order", "field__sort_order"]

    def __str__(self) -> str:
        """Return user-friendly string representation."""
        if self.delete_marker:
            return "Delete marker"
        else:
            return f"{self.label}"
