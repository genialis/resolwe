""".. Ignore pydocstyle D400.

========
Listener
========

Standalone client used as a contact point for executors. It uses zeromq
socket for communication.

.. autoclass:: resolwe.flow.managers.listener.ExecutorListener
    :members:

"""

import asyncio
import datetime
import logging
import os
from collections import defaultdict
from contextlib import suppress
from functools import lru_cache
from time import time
from typing import Any, ChainMap, Dict, Iterable, List, Optional, Set, Tuple, Union

import zmq
import zmq.asyncio
from asgiref.sync import async_to_sync
from channels.db import database_sync_to_async
from channels.layers import get_channel_layer
from django.conf import settings
from django.contrib.auth import get_user_model
from django.core.exceptions import ValidationError
from django.db import connections, transaction
from django.db.backends.signals import connection_created
from django.utils.timezone import now

from resolwe.auditlog.auditmanager import audit_context
from resolwe.flow.executors.socket_utils import (
    BaseProtocol,
    Message,
    MessageProcessingEventType,
    PeerIdentity,
    Response,
    ResponseStatus,
)
from resolwe.flow.executors.zeromq_utils import ZMQCommunicator
from resolwe.flow.managers import consumer
from resolwe.flow.managers.listener.metrics import (
    METRICS_EXPORT_INTERVAL,
    metrics_reporter,
)
from resolwe.flow.managers.protocol import WorkerProtocol
from resolwe.flow.managers.state import LISTENER_CONTROL_CHANNEL  # noqa: F401
from resolwe.flow.models import Data, Storage, Worker
from resolwe.flow.models.entity import (
    entity_search_queue_backlog,
    rebuild_entity_search,
)
from resolwe.flow.utils import iterate_schema
from resolwe.storage.models import AccessLog
from resolwe.test.utils import ignore_in_tests, is_testing
from resolwe.utils import BraceMessage as __

from .authenticator import ZMQAuthenticator

# Register plugins by importing them.
from .basic_commands_plugin import BasicCommands  # noqa: F401
from .bootstrap_plugin import BootstrapCommands  # noqa: F401
from .plugin import listener_plugin_manager as plugin_manager
from .python_process_plugin import PythonProcess  # noqa: F401
from .redis_cache import RedisLockStatus, cache_manager, redis_server

# Unique redis object to use in listener.

logger = logging.getLogger(__name__)
User = get_user_model()

# The message stored in the process warnings when a stalled data object is
# requeued. The number of requeues is determined by counting the warnings
# starting with this prefix, so it must stay stable between requeues.
STALLED_DATA_WARNING = (
    "Processing was requeued: it was interrupted before the task was submitted"
)

# The timeouts (in seconds) applied to every database connection opened by the
# listener process. Without them a command handler blocked on a database lock
# waits indefinitely: it occupies one of the handler slots and the worker gets
# no reply until its own (much longer) timeout expires, so the actual reason of
# the failure is never recorded. The lock timeout stays below the write
# timeout, so a blocked write fails as a lock error.
DEFAULT_DATABASE_LOCK_TIMEOUT = 10
DEFAULT_DATABASE_STATEMENT_TIMEOUT = 600
DATABASE_TIMEOUTS_DISPATCH_UID = "resolwe.flow.managers.listener.database_timeouts"


def set_database_timeouts(sender, connection, **kwargs):
    """Set the lock and statement timeouts on the given database connection.

    Connected to the ``connection_created`` signal when the listener is
    created, so the timeouts apply to every database connection the listener
    process opens (the command handlers run in a thread pool and every thread
    has its own connection).

    The timeouts are read from the settings ``LISTENER_DATABASE_LOCK_TIMEOUT``
    and ``LISTENER_DATABASE_STATEMENT_TIMEOUT`` (in seconds). The value
    ``None`` (or ``0``) disables the respective timeout.
    """
    if connection.vendor != "postgresql":
        return
    timeouts = {
        "lock_timeout": getattr(
            settings, "LISTENER_DATABASE_LOCK_TIMEOUT", DEFAULT_DATABASE_LOCK_TIMEOUT
        ),
        "statement_timeout": getattr(
            settings,
            "LISTENER_DATABASE_STATEMENT_TIMEOUT",
            DEFAULT_DATABASE_STATEMENT_TIMEOUT,
        ),
    }
    with connection.cursor() as cursor:
        for name, seconds in timeouts.items():
            if seconds:
                # The parameters are set for the whole session (the last
                # argument) in milliseconds. The SET command does not accept
                # query parameters, so set_config is used instead.
                cursor.execute(
                    "SELECT set_config(%s, %s, false)",
                    [name, str(int(seconds * 1000))],
                )


def enable_database_timeouts():
    """Apply the database timeouts to the connections of this process.

    Future connections are handled through the ``connection_created`` signal,
    the connections already open in the current thread are updated immediately.
    """
    connection_created.connect(
        set_database_timeouts, dispatch_uid=DATABASE_TIMEOUTS_DISPATCH_UID
    )
    for connection in connections.all(initialized_only=True):
        if connection.connection is not None:
            set_database_timeouts(type(connection), connection)


# Public and private key read from the environment. When the environment does not
# exist (for instance when running tests), default key is used.
# The default key can only be used when the DEBUG setting is set to True.
DEFAULT_LISTENER_PUBLIC_KEY = "*%z%0!H7z84uT^]Gwz89:YQr#@Wm=qB(9Ao+qQ^K"
DEFAULT_LISTENER_PRIVATE_KEY = ":M-RdvbLHztG+FaaYdp}RKV-fajY}$QT[+XgWD{="
env_public_key = os.getenv("LISTENER_PUBLIC_KEY", DEFAULT_LISTENER_PUBLIC_KEY)
env_private_key = os.getenv("LISTENER_PRIVATE_KEY", DEFAULT_LISTENER_PRIVATE_KEY)

if not settings.DEBUG:
    assert (
        env_private_key != DEFAULT_LISTENER_PRIVATE_KEY
        and env_public_key != DEFAULT_LISTENER_PUBLIC_KEY
    ), "Must set private and public listener key when not running in debug mode"

# Make sure listener private and public keys are encoded.
LISTENER_PUBLIC_KEY = env_public_key.encode()
LISTENER_PRIVATE_KEY = env_private_key.encode()

if not settings.DEBUG:
    assert (
        LISTENER_PRIVATE_KEY != DEFAULT_LISTENER_PRIVATE_KEY
        and LISTENER_PUBLIC_KEY != DEFAULT_LISTENER_PUBLIC_KEY
    ), "Must set private and public listener key when not running in debug mode"


class Processor:
    """Process the messages sent by the workers.

    Some of the data attributes are cached by redis.

    Important: the consistincy of the cache is guaranteed only when the
    `_update_data`  or `_save_data` method is used to save data.
    """

    def __init__(self, listener: "ListenerProtocol"):
        """Initialize variables."""
        self._listener = listener
        self._return_codes: Dict[PeerIdentity, int] = dict()

    def get_data_fields(self, data_id: int, field_names: Union[List[str], str]) -> Any:
        """Get the data fields for the data with the given id.

        Note: no permission check is done so only call this method on Data
            objects user is clear to access.

        :attr data_id: the id of the data object.
        :attr field_names: the names of the fields. This can be a sequence or
            a string.
        :return: a single value when field_names is a string or a tuple of
            values when it is a sequence of strings.
        """
        identifiers = (data_id,)

        fields = [field_names] if isinstance(field_names, str) else field_names
        # Retrieve the cached data. If no data is cached the result is empty dict.
        cached_data = cache_manager.get(Data, identifiers) or {}
        # Retrieve the missing fields from the database.
        database_fields = {field for field in fields if field not in cached_data}

        # Make sure to only read the data if database fields are not empty.
        # Django interprets empty dict as "read all fields".
        database_data = {}
        if database_fields:
            database_data = (
                Data.objects.filter(pk=data_id).values(*database_fields).get()
            )
        if database_data:
            self._cache_data(data_id, database_data)
        # Return the combined results, with database data taking precedence.
        combined = ChainMap(database_data, cached_data)
        result = [combined[field_name] for field_name in fields]
        return result[0] if isinstance(field_names, str) else result

    @ignore_in_tests(lru_cache(maxsize=100))
    def contributor_id(self, data_id: int) -> int:
        """Get the id of the user that created the given data object.

        This function is cached since contributor is immutable, except in tests,
        where ids may be reused.
        """
        return self.contributor(data_id).id

    @ignore_in_tests(lru_cache(maxsize=100))
    def contributor(self, data_id: int):
        """Get the user that created the given data objects.

        This function is cached since contributor is immutable, except in tests,
        where ids may be reused.
        """
        return User.objects.get(data__id=data_id)

    def data(self, data_id: int) -> Data:
        """Get the data object for the given data id.

        Use with caution: loading the entire data object is slow.
        """
        return Data.objects.get(pk=data_id)

    def worker(self, data_id: int) -> Worker:
        """Get the worker object.

        The evaluation is done when needed in order not to make potentially
        failing SQL query in the constructor.

        This method uses Django ORM.
        """
        return Worker.objects.get(data=data_id)

    def storage_fields(self, data_id) -> Set[str]:
        """Get the names of storage fields in the schema.

        :attrs data_id: the id of the data object to get the fields for.
        """
        output_schema = self.get_data_fields(data_id, "process__output_schema")
        return {
            field_name
            for schema, _, field_name in iterate_schema({}, output_schema)
            if schema["type"].startswith("basic:json:")
        }

    def save_storage(self, key: str, content: str, data: Data) -> Storage:
        """Save storage field and add it to the given data.

        :return: the pk of the saved storage object.
        :raise TypeError: when the data object does not exist.
        """

        storage_pk = data.output.get(key)
        storage_defaults = {
            "json": content,
            "name": f"Storage for data id {data.pk}",
            "contributor_id": data.contributor_id,
        }
        storage: Storage = Storage.objects.update_or_create(
            pk=storage_pk, defaults=storage_defaults
        )[0]
        storage.data.add(data)
        return storage

    def _unlock_all_inputs(self, data_id: int):
        """Unlock all data objects that were locked by the given data.

        If exception occurs during unlocking we can not do much but ignore it.
        The method is called when dispatcher is nudged.
        """
        with suppress(Exception):
            query = AccessLog.objects.filter(cause_id=data_id)
            query.update(finished=now())

    def _choose_worst_status(self, status1: str, status2: str) -> str:
        """Get more problematic status of the two.

        Assumption: statuses in Data.STATUS_CHOICES are ordered from least
            to most problematic.

        :raises AssertionError: when status1 or status2 do not represent
            possible status of Data object.

        """
        statuses = [status[0] for status in Data.STATUS_CHOICES]
        assert status1 in statuses
        assert status2 in statuses
        return max([status1, status2], key=lambda status: statuses.index(status))

    def _save_error(self, data: Data, error: str):
        """Log error to Data object, ignore possible exceptions.

        The status of Data object is changed to ``Data.STATUS_ERROR``.
        """
        logger.debug("Saving error to data object %s", data.id)
        if error not in data.process_error:
            data.process_error.append(error)
        data.status = Data.STATUS_ERROR
        try:
            self._save_data(data, ["process_error", "status"])
        except Exception:
            logger.exception("Error when saving error to the data object.")

    def _log_exception(
        self,
        data: Data,
        error: str,
        extra: Optional[dict] = None,
        save_to_data_object: bool = True,
    ):
        """Log current exception and optionally store it to the data object.

        When argument ``save_to_data_object`` is false the status of the
        data object is not changed.
        """
        if extra is None:
            extra = dict()
        extra.update({"data_id": data.id})
        logger.exception(error, extra=extra)
        if save_to_data_object:
            self._save_error(data, error)

    def _log_error(
        self,
        data: Data,
        error: str,
        extra: dict = {},
        save_to_data_object: bool = True,
    ):
        """Log error and optionally store it to the data object.

        When argument ``save_to_data_object`` is false the status of the
        data object is not changed.
        """
        extra.update({"data_id": data.id})
        logger.error(error, extra=extra)
        if save_to_data_object:
            assert data is not None, "Can not save error to None object."
            self._save_error(data, error)

    def _cache_data(self, data_id: int, values: Dict[str, Any]):
        """Update the redis cache of the data object when the transaction commits.

        A failed update is logged and the entry cleared: the reads fall back to
        the database only for the fields missing from the cache.
        """
        values = dict(values)

        def update_cache():
            """Update the cache, clear the entry on failure."""
            try:
                cache_manager.update_cache(Data, (data_id,), values)
            except Exception:
                logger.exception(
                    __("Could not update the cache of the data object {}.", data_id)
                )
                with suppress(Exception):
                    cache_manager.clear(Data, (data_id,))

        transaction.on_commit(update_cache)

    def _save_data(self, data: Data, changes: Union[list[str], dict[str, Any]]):
        """Update the data object with the given id.

        :attr changes: dictionary with changes to be saved or a list of fields that
            were modified.
        :attr data_id: the given data id.

        :raises: exception when data object cannot be saved.
        """
        if isinstance(changes, list):
            changes_dict = {field: getattr(data, field) for field in changes}
            update_fields = changes
        else:
            changes_dict = changes
            update_fields = changes.keys()
            for attribute, value in changes_dict.items():
                setattr(data, attribute, value)
        data.save(update_fields=update_fields)
        self._cache_data(data.id, changes_dict)

    def _update_data(self, data_id: int, changes: Dict[str, Any]):
        """Update the data object with the given id.

        Changes are dictionary mapping from field names to field values.

        :attr changes: dictionary with changes to be saved.
        :attr data_id: the given data id.

        :raises: exception when data object cannot be saved.
        """
        if changes:
            Data.objects.filter(pk=data_id).update(**changes)
            self._cache_data(data_id, changes)

    def _update_worker(self, data_id: int, changes: Dict[str, Any]):
        """Update the worker object for the given data.

        :raises: exception when data object cannot be saved.
        """
        Worker.objects.filter(data__pk=data_id).update(**changes)
        self._cache_data(
            data_id, {f"worker__{key}": value for key, value in changes.items()}
        )

    def _save_database_terminate(self, data_id: int):
        """Save error to the database."""
        data = self.data(data_id)
        self._save_error(data, "Processing was cancelled.")

    async def terminate(self, peer_identity: PeerIdentity):
        """Send the terminate command to the worker for the given data object.

        Peer should terminate by itself and send finish message back to us.
        """
        try:
            data_id = int(peer_identity)
            with audit_context(context_id=f"listener-terminate-{data_id}"):
                await database_sync_to_async(
                    self._save_database_terminate, thread_sensitive=False
                )(data_id)
            logger.debug("Sending terminate command to the peer '%s'.", peer_identity)
            await self._listener.communicator.send_command(
                Message.command("terminate", "Terminate worker"),
                peer_identity=peer_identity,
                timeout=5,
            )
            logger.debug("Terminate command to the peer '%s' sent.", peer_identity)
        except Exception:
            logger.exception("Error terminating worker.")

    async def peer_not_responding(self, data_id: int):
        """Peer is not responding, abort the processing.

        TODO: what to do with unresponsive peer which wakes up later and
        starts sending commands to the listener? Currently the situation
        is handled by sending "terminate" command to it and ignore its
        commands.
        """

        def update_database():
            """Update the database status."""
            with transaction.atomic():
                error_message = "Processing task is not responding."
                data = self.data(data_id)
                self._log_error(data, error_message)
                self._save_data(data, ["process_error", "status"])
                self._update_worker(data_id, {"status": Worker.STATUS_NONRESPONDING})

        logger.debug(__("Peer with id={} is not responding.", data_id))
        with audit_context(context_id=f"listener-nonresponsive-{data_id}"):
            await database_sync_to_async(update_database, thread_sensitive=False)()
            await self.notify_dispatcher_abort_async(data_id)

    def _process_stalled_data(self) -> Tuple[List[int], List[int]]:
        """Find data objects whose dispatch was interrupted and requeue them.

        The dispatcher commits the data object status change from RESOLVING to
        WAITING before the task is actually submitted to the workload
        connector: the submission runs in an on-commit hook and stamps the
        ``scheduled`` field just before handing the task over to the
        connector. When the manager process is killed (or the submission
        fails) inside this window, the data object stays in the WAITING status
        forever: the dispatcher only scans for RESOLVING objects and no
        executor (possibly not even a worker object) exists that would trigger
        the regular non-responsive cleanup.

        Detect such objects and reset their status back to RESOLVING so any
        running dispatcher can pick them up again. To avoid endless loops when
        the dispatch itself keeps failing, give up after a certain number of
        requeues and mark the data object failed.

        Objects with the ``scheduled`` timestamp set are handled with extra
        care: the timestamp is stamped just before the task is handed to the
        workload connector, and a submitted task may legitimately sit in an
        external queue (for instance Kubernetes) for a long time without any
        activity. Such objects are only requeued when the workload connector
        positively confirms that the task is not queued or running anymore:
        either it was never created (the manager was killed in the middle of
        the submission) or it can never run again (for instance the job failed
        permanently due to a hardware failure). When the connector cannot
        determine the task state, the object is left alone and is eventually
        failed by ``check_workers`` through the worker non-responsiveness
        timeout.

        :returns: the tuple with the list of requeued data ids and the list of
            data ids marked as failed.
        """
        timeout = getattr(settings, "FLOW_MANAGER_REQUEUE_TIMEOUT", 600)
        max_requeues = getattr(settings, "FLOW_MANAGER_REQUEUE_MAX_ATTEMPTS", 3)
        cutoff = now() - datetime.timedelta(seconds=timeout)

        requeued: List[int] = []
        failed: List[int] = []

        def process_object(data_id: int, **lock_filters):
            """Lock the stalled object, re-verify its state and requeue it.

            The lock_filters must re-check the conditions that made the object
            a rescue candidate, so objects picked up between the candidate
            query and the lock are left alone. When requeueing does not help
            after too many attempts, the object is marked failed instead.
            """
            with transaction.atomic():
                data = (
                    Data.objects.select_for_update()
                    .filter(pk=data_id, status=Data.STATUS_WAITING, **lock_filters)
                    .first()
                )
                if data is None:
                    # The object was picked up while waiting for the lock.
                    return
                requeue_count = sum(
                    1
                    for warning in data.process_warning
                    if warning.startswith(STALLED_DATA_WARNING)
                )
                if requeue_count < max_requeues:
                    logger.warning(
                        __("Requeueing stalled data object with id {}.", data.pk)
                    )
                    data.process_warning.append(
                        f"{STALLED_DATA_WARNING} "
                        f"(attempt {requeue_count + 1} of {max_requeues})."
                    )
                    data.status = Data.STATUS_RESOLVING
                    data.scheduled = None
                    self._save_data(data, ["process_warning", "status", "scheduled"])
                    self._update_worker(
                        data.pk, changes={"status": Worker.STATUS_PREPARING}
                    )
                    requeued.append(data.pk)
                else:
                    logger.error(
                        __(
                            "Marking stalled data object with id {} as failed "
                            "after {} requeues.",
                            data.pk,
                            max_requeues,
                        )
                    )
                    self._save_error(
                        data,
                        "Processing was interrupted before the task could "
                        f"run and requeueing it {max_requeues} times did "
                        "not help.",
                    )
                    self._update_worker(
                        data.pk, changes={"status": Worker.STATUS_ERROR_PREPARING}
                    )
                    failed.append(data.pk)
                self._unlock_all_inputs(data.pk)

        # Objects claimed by a dispatcher but never submitted to the workload
        # connector. Processes that never run in the executor (processes
        # without a run section and workflows) legitimately park their
        # objects in the waiting status without the scheduled timestamp, so
        # they must be left alone; the exclusions below mirror the
        # run_in_executor condition in the dispatcher data scan.
        unsubmitted = (
            Data.objects.filter(
                status=Data.STATUS_WAITING,
                scheduled__isnull=True,
                modified__lt=cutoff,
            )
            .exclude(process__run={})
            .exclude(process__run__language="workflow")
            .values_list("pk", flat=True)
        )
        for data_id in unsubmitted:
            process_object(data_id, scheduled__isnull=True, modified__lt=cutoff)

        # Objects submitted to the workload connector whose task is not
        # queued or running anymore. The connector queries may take a while,
        # so they must run outside the transaction; the scheduled timestamp
        # re-check in the lock filters guarantees the object was not touched
        # in the meantime. The objects are grouped by their workload connector
        # so each connector is queried once with all its candidates.
        submitted = Data.objects.filter(
            status=Data.STATUS_WAITING, scheduled__isnull=False, scheduled__lt=cutoff
        ).select_related("process")
        for connector, candidates in self._candidates_by_connector(submitted).items():
            tasks_active = self._connector_tasks_active(connector, candidates)
            for data in candidates:
                if tasks_active.get(data.pk) is False:
                    process_object(data.pk, scheduled=data.scheduled)

        return requeued, failed

    def _candidates_by_connector(
        self, data_objects: Iterable[Data]
    ) -> Dict[Any, List[Data]]:
        """Group the given data objects by their workload connector."""
        # Import locally to keep the import time managers module dependency
        # graph intact.
        from resolwe.flow import managers

        grouped: Dict[Any, List[Data]] = defaultdict(list)
        for data in data_objects:
            try:
                grouped[managers.manager.get_workload_connector(data)].append(data)
            except Exception:
                logger.exception(
                    __(
                        "Error determining the workload connector for the "
                        "data object with id {}.",
                        data.pk,
                    )
                )
        return grouped

    def _connector_tasks_active(
        self, connector, data_objects: List[Data]
    ) -> Dict[int, Optional[bool]]:
        """Check with the workload connector if the tasks can still run.

        :returns: the mapping from the data object primary key to ``True``
            when its task is queued or running, ``False`` when it is known it
            can never run (anymore) and ``None`` when the state cannot be
            determined. On errors an empty mapping is returned, leaving all
            the objects alone.
        """
        try:
            return connector.is_active_bulk(data_objects)
        except Exception:
            logger.exception(
                __(
                    "Error checking the workload connector for the tasks of "
                    "data objects with ids {}.",
                    [data.pk for data in data_objects],
                )
            )
            return {}

    async def requeue_stalled_data(self):
        """Requeue data objects whose dispatch was interrupted.

        See :meth:`_process_stalled_data` for details. After the requeue the
        dispatcher is nudged to pick the objects up again.
        """
        try:
            with audit_context(context_id="listener-requeue-stalled"):
                requeued, _ = await database_sync_to_async(
                    self._process_stalled_data, thread_sensitive=False
                )()
            for data_id in requeued:
                await consumer.send_event(
                    {
                        WorkerProtocol.COMMAND: WorkerProtocol.COMMUNICATE,
                        WorkerProtocol.COMMUNICATE_EXTRA: {"data_id": data_id},
                    }
                )
        except Exception:
            logger.exception("Error requeueing stalled data objects.")

    def _can_process_object(
        self, worker_status: str, data_status: str, command_name: str
    ) -> bool:
        """Check if the given data and worker status are ok to process.

        When data is in Data.STATUS_ERROR some commands are still allowed:
        - referenced_files: to store a list of filest to a data object.
        - finish: to set a return code and finalize the data object.
        -
        """
        acceptable_worker_statuses = (
            Worker.STATUS_PROCESSING,
            Worker.STATUS_PREPARING,
            Worker.STATUS_FINISHED_PREPARING,
        )
        unacceptable_data_statuses = (
            Data.STATUS_DONE,
            Data.STATUS_DIRTY,
            Data.STATUS_ERROR,
        )

        if worker_status not in acceptable_worker_statuses:
            return False

        allowed_commands_error = ["referenced_files", "finish"]
        if data_status == Data.STATUS_ERROR and command_name in allowed_commands_error:
            return True

        return data_status not in unacceptable_data_statuses

    def process_command(self, identity: PeerIdentity, message: Message) -> Response:
        """Process a single command from the peer.

        This command is run in the database_sync_to_async so it is safe to
        perform Django ORM operations inside.

        All exceptions will be handled and logged inside this method. The error

        """
        data_id = abs(int(identity))
        # Do not proccess messages from Workers that have already finish
        # processing data objects.
        worker_status, data_status, started = self.get_data_fields(
            data_id, ["worker__status", "status", "started"]
        )
        if not self._can_process_object(
            worker_status, data_status, message.command_name
        ):
            return message.respond_error(
                f"Unable to process the data object {data_id} with status {data_status}."
            )
        handler_name = f"handle_{message.command_name}"
        logger.debug(__("Message for handler {} received.", handler_name))
        handler = plugin_manager.get_handler(message.command_name)
        if not handler:
            error = f"Unknow command '{message.command_name}'."
            self._log_error(self.data(data_id), error, save_to_data_object=False)
            return message.respond_error(error)

        # Set the data started on the first command.
        if started is None:
            self._save_data(self.data(data_id), {"started": now()})

        try:
            logger.debug(__("Invoking handler {}.", handler_name))
            response = handler(data_id, message, self)
            # Check if data status was changed by the handler.
            if self.get_data_fields(data_id, "status") == Data.STATUS_ERROR:
                response.status = ResponseStatus.ERROR
            return response
        except ValidationError as err:
            error = (
                f"Validation error when running handler {handler_name} for "
                f"Data object with the id {data_id}: {err}."
            )
            self._log_exception(self.data(data_id), error)
            return message.respond_error("Validation error")
        except Exception as err:
            error = (
                f"Exception when running handler {handler_name} for data "
                f"object with the id {data_id}: {err}."
            )
            self._log_exception(self.data(data_id), error)
            return message.respond_error(f"Error in command handler '{handler_name}'.")

    def notify_dispatcher_abort(self, data_id: int):
        """Notify dispatcher that processing was aborted.

        .. IMPORTANT::

            This only makes manager's state consistent and doesn't
            affect Data object in any way.

        :param obj: The Channels message object. Command object format:

            .. code-block:: none

                {
                    'command': 'abort',
                    'data_id': [id of the :class:`~resolwe.flow.models.Data` object
                               this command was triggered by],
                }
        """
        async_to_sync(self.notify_dispatcher_abort_async)(data_id)

    async def notify_dispatcher_abort_async(self, data_id: int):
        """Notify dispatcher that processing was aborted.

        :param obj: The Channels message object. Command object format:

            .. code-block:: none

                {
                    'command': 'abort',
                    'data_id': [id of the :class:`~resolwe.flow.models.Data` object
                               this command was triggered by],
                }
        """
        await database_sync_to_async(self._unlock_all_inputs, thread_sensitive=False)(
            data_id
        )
        await consumer.send_event(
            {
                WorkerProtocol.COMMAND: WorkerProtocol.ABORT,
                WorkerProtocol.DATA_ID: data_id,
                WorkerProtocol.FINISH_COMMUNICATE_EXTRA: {
                    "executor": getattr(settings, "FLOW_EXECUTOR", {}).get(
                        "NAME", "resolwe.flow.executors.local"
                    ),
                },
            }
        )
        logger.debug("notify_dispatcher_abort: consumer event sent")

    def notify_dispatcher_finish(self, data_id: int):
        """Notify dispatcher that the processing is finished.

        See ``notify_dispatcher_abort`` for message format.
        """
        async_to_sync(self.notify_dispatcher_finish_async)(data_id)

    async def notify_dispatcher_finish_async(self, data_id: int):
        """Notify dispatcher that the processing is finished.

        See ``notify_dispatcher_abort`` for message format.
        """
        await database_sync_to_async(self._unlock_all_inputs, thread_sensitive=False)(
            data_id
        )
        await consumer.send_event(
            {
                WorkerProtocol.COMMAND: WorkerProtocol.FINISH,
                WorkerProtocol.DATA_ID: data_id,
                WorkerProtocol.FINISH_COMMUNICATE_EXTRA: {
                    "executor": getattr(settings, "FLOW_EXECUTOR", {}).get(
                        "NAME", "resolwe.flow.executors.local"
                    ),
                },
            }
        )


class ListenerProtocol(BaseProtocol):
    """Listener protocol implementation."""

    def __init__(
        self,
        hosts: List[str],
        port: int,
        protocol: str,
        zmq_socket: Optional[zmq.asyncio.Socket] = None,
        max_concurrent_commands: int = 10,
    ):
        """Initialize."""
        if zmq_socket is None:
            zmq_context: zmq.asyncio.Context = zmq.asyncio.Context.instance()
            auth = ZMQAuthenticator.instance(zmq_context)
            auth.start()
            zmq_socket = zmq_context.socket(zmq.ROUTER)
            # Configure keys and start the server.
            zmq_socket.curve_secretkey = LISTENER_PRIVATE_KEY
            zmq_socket.curve_publickey = LISTENER_PUBLIC_KEY
            zmq_socket.curve_server = True
            zmq_socket.setsockopt(zmq.ROUTER_HANDOVER, 1)
            for host in hosts:
                zmq_socket.bind(f"{protocol}://{host}:{port}")

        super().__init__(
            ZMQCommunicator(zmq_socket, "listener <-> workers", logger),
            logger,
            max_concurrent_commands,
            metrics_reporter,
        )
        self.communicator.heartbeat_handler = self.heartbeat_handler
        self._message_processor = Processor(self)

    async def heartbeat_handler(self, peer_identity: PeerIdentity):
        """Handle the heartbeat messages."""
        # The redis key contains the timestamp when the worker was last seen.
        # When the key does not exist in the redis database create one with the
        # current timestamp.
        try:
            one_hour = 3600
            one_day = 24 * one_hour
            data_id = abs(int(peer_identity))
            redis_key = f"resolwe-worker-{data_id}"
            redis_server.set(redis_key, int(time()))

            # Make sure the expiration time is longer than the highest timeout
            # (currently one week). Otherwise the entry will expire before the timeout
            # is reached.
            redis_server.expire(redis_key, 8 * one_day)
        except Exception:
            logger.exception("Exception in heartbeat handler.")

    async def heartbeat_task(self, check_interval=60):
        """Periodically check workers.

        This task must be cancelled to stop.

        :attr check_interval: how many seconds to wait between two consecutive
            checks.
        """
        while True:
            logger.debug("Checking workers.")
            await self.check_workers()
            await self._message_processor.requeue_stalled_data()
            await asyncio.sleep(check_interval)

    async def entity_search_task(self, interval: float):
        """Periodically rebuild the search vectors of the queued entities.

        Writers of annotation values only queue the entities, see
        :func:`~resolwe.flow.models.entity.rebuild_entity_search`. This task must be
        cancelled to stop.

        :attr interval: how many seconds to wait between two consecutive rebuilds.
        """
        while True:
            try:
                with audit_context(context_id="listener-entity-search"):
                    await database_sync_to_async(
                        rebuild_entity_search, thread_sensitive=False
                    )()
            except Exception:
                logger.exception("Error rebuilding the entity search vectors.")
            await asyncio.sleep(interval)

    async def entity_search_queue_metrics_task(self, interval: float):
        """Periodically report the backlog of the entity search queue.

        The backlog is reported also when the rebuilds are disabled, so a queue that
        nobody drains shows up in the metrics. This task must be cancelled to stop.

        :attr interval: how many seconds to wait between two consecutive reports.
        """
        while True:
            try:
                length, age = await database_sync_to_async(
                    entity_search_queue_backlog, thread_sensitive=False
                )()
                metrics_reporter.report_entity_search_queue(length, age)
            except Exception:
                logger.exception("Error reading the entity search queue backlog.")
            await asyncio.sleep(interval)

    async def check_workers(self):
        """Check all workers and possibly mark them as stalled."""

        def get_data():
            """Get the data from the database.

            The list of workers in non-final state should not be long and can
            be safely stored in a list.
            """
            return list(
                Worker.objects.exclude(status__in=Worker.FINAL_STATUSES).values_list(
                    "data_id", "status"
                )
            )

        default_timeout = 600
        one_hour = 3600
        one_day = 24 * one_hour

        non_responsive_timeout = {
            Worker.STATUS_FINISHED_PREPARING: 2 * one_hour,
            Worker.STATUS_PREPARING: 7 * one_day,
        }

        current_timestamp = int(time())
        authenticator = (
            ZMQAuthenticator.instance() if ZMQAuthenticator.has_instance() else None
        )
        # Snapshot the authorization keys before reading the active workers:
        # an entry added while the query below runs may belong to a worker
        # created after the query results were computed, so it must not be
        # pruned against the stale list of active data ids.
        authorization_keys = (
            authenticator.authorization_keys() if authenticator else set()
        )
        active_workers = await database_sync_to_async(
            get_data, thread_sensitive=False
        )()
        # Drop the authorization entries of the workers that are finished so
        # they do not accumulate for the process lifetime.
        if authenticator is not None:
            authenticator.prune_authorizations(
                {data_id for data_id, _ in active_workers}, authorization_keys
            )
        for data_id, worker_status in active_workers:
            redis_key = f"resolwe-worker-{data_id}"
            last_seen = redis_server.get(redis_key)
            if last_seen is None:
                redis_server.set(redis_key, current_timestamp)
                # Make sure the expiration time is longer than the highest timeout
                # (currently one week). Otherwise the entry will expire before the
                # timeout is reached.
                redis_server.expire(redis_key, 8 * one_day)
            else:
                last_seen = int(last_seen)
            without_heartbeat = current_timestamp - (last_seen or current_timestamp)
            logger.debug(
                __(
                    "Worker {} with status {} not seen {} seconds.",
                    data_id,
                    worker_status,
                    without_heartbeat,
                )
            )
            if without_heartbeat > non_responsive_timeout.get(
                worker_status, default_timeout
            ):
                try:
                    logger.info(
                        __(
                            "Worker {} with status {} marked non-responsive.",
                            data_id,
                            worker_status,
                        )
                    )
                    await self._message_processor.peer_not_responding(data_id)
                except Exception:
                    self.logger.exception(
                        "Exception updating unresponsive peer status."
                    )

    def _handle_lock_message_error(
        self, lock_status: RedisLockStatus, received_message: Message
    ) -> Response:
        """Construct and return the message to be sent."""
        message = f"Message {received_message.uuid} "
        match lock_status:
            case RedisLockStatus.OK:
                message += "already processed with OK status."
                response_method = received_message.respond_skip
            case RedisLockStatus.ERROR:
                message += "already processed with error status."
                response_method = received_message.respond_error
            case RedisLockStatus.PROCESSING:
                message += "is processing."
                response_method = received_message.respond_skip
        logger.debug(message)
        return response_method(message)

    async def extend_processing_lock(
        self,
        data_id: int,
        message_uuid: str,
        refresh_interval: int = 3 * 60,
        extend_for: int = 5 * 60,
    ):
        """Extend the processing lock for the given message.

        :attr refresh_interval: extend the key every this many seconds.
        :attr extend_for: set the key TTL to this many seconds.
        """
        while True:
            await asyncio.sleep(refresh_interval)
            try:
                if not cache_manager.extend_lock(
                    Data, (data_id, message_uuid), valid_for=extend_for
                ):
                    logger.error(
                        __(
                            "Failed to extend the processing lock for the message "
                            "{} of the data object with the id {}.",
                            message_uuid,
                            data_id,
                        )
                    )
            except Exception:
                logger.exception("Error extending lock.")

    async def default_command_handler(
        self, received_message: Message, peer_identity: PeerIdentity
    ) -> Response:
        """Process command.

        Lock the command before the processing starts and unlock it when it finishes.
        """
        response: Optional[Response] = None
        extend_lock_task: Optional[asyncio.Task] = None

        # Handle the liveness probe in a special way (no access control is needed).
        if received_message.command_name == "liveness_probe":
            return received_message.respond("OK")

        try:
            data_id = abs(int(peer_identity))
        except Exception:
            error = f"Unable to parse the identity {peer_identity!r}."
            self.logger.error(error)
            return received_message.respond_error(error)

        try:
            # Check that the client is valid and can process the data object.
            # Before any processing make sure the client is valid and has the permission to
            # process the data object.
            key = received_message.client_id
            authenticator = ZMQAuthenticator.instance()
            if not authenticator.can_access_data(key, data_id):
                error_message = (
                    f"Client with key {key!r} is not allowed to process the data object "
                    f"with id {data_id}."
                )
                self.logger.error(error_message)
                return received_message.respond_error(error_message)
        except Exception:
            error = f"Client {received_message.client_id!r} is not valid."
            return received_message.respond_error(error)

        with audit_context(context_id=f"listener-{data_id}-{received_message.uuid}"):
            try:
                # Try to lock the specific message for the data object. If locked it means
                # the message was/is being processed by some other listener.
                # If the listener crashes after successfully obtaining the lock, it will be
                # released automatically after five minutes.
                # If the processing of the message takes longer than 10 minutes, then same
                # message can be processed twice. We can avoid processing the message twice
                # but then all processes that have messages in the listener queue will fail
                # if the listener chashes.
                success, lock_status = cache_manager.lock(
                    Data, [(data_id, received_message.uuid)]
                )[0]
                if not success:
                    response = self._handle_lock_message_error(
                        lock_status, received_message
                    )
                else:
                    extend_lock_task = asyncio.create_task(
                        self.extend_processing_lock(data_id, received_message.uuid)
                    )
                    response = await database_sync_to_async(
                        self._message_processor.process_command, thread_sensitive=False
                    )(peer_identity, received_message)
            finally:
                # Stop the extend lock task.
                if extend_lock_task is not None:
                    extend_lock_task.cancel()
                # Something crashed during processing and the response was not created.
                # Send a generic error response.
                if response is None:
                    response = received_message.respond_error(
                        "Error processing message."
                    )
                # Unlock the message.
                if response.response_status == ResponseStatus.ERROR:
                    unlock_status = RedisLockStatus.ERROR
                else:
                    unlock_status = RedisLockStatus.OK
                cache_manager.unlock(
                    Data, [(data_id, received_message.uuid)], status=unlock_status
                )
        self.logger.debug(__("Response time: {}", received_message.time_elapsed()))
        return response

    async def post_finish(self, message: Message, peer_identity: PeerIdentity):
        """Notify dispatcher after finish command was received."""
        try:
            data_id = abs(int(peer_identity))
            with suppress(Data.DoesNotExist):
                await self._message_processor.notify_dispatcher_finish_async(data_id)
        except Exception:
            logger.exception("Error processing post finish command.")

    async def post_init_completed(self, message: Message, peer_identity: PeerIdentity):
        """Sent metrics about preparation phase duration."""
        with suppress(Exception):
            data_id = abs(int(peer_identity))
            started: datetime.datetime = (
                await database_sync_to_async(
                    self._message_processor.get_data_fields,
                    thread_sensitive=False,
                )(data_id, ["started"])
            )[0]
            try:
                metrics_reporter.event(
                    MessageProcessingEventType.PREPARATION_FINISHED,
                    message,
                    peer_identity,
                    started=started.timestamp(),
                )
            except:
                logger.exception("Error processing post init_completed command.")


def handle_exceptions(loop, context):
    """Log uncaught exceptions in asyncio."""
    msg = context.get("exception", context["message"])
    future = context.get("future")
    if future is not None:
        name = future.get_coro().__name__
        logger.error(f"Caught exception from {name}: {msg}")
    else:
        logger.error(f"Caught exception: {msg}")


class ExecutorListener:
    """The contact point implementation for executors."""

    def __init__(
        self,
        *args,
        **kwargs,
    ):
        """Initialize."""
        # Read socket parameters.
        self._hosts = list(
            kwargs.get(
                "hosts",
                getattr(settings, "LISTENER_CONNECTION", {}).get(
                    "hosts", {"local": "127.0.0.1"}
                ),
            ).values()
        )

        self.port = kwargs.get(
            "port", getattr(settings, "LISTENER_CONNECTION", {}).get("port", 53892)
        )
        self.protocol = kwargs.get(
            "protocol",
            getattr(settings, "LISTENER_CONNECTION", {}).get("protocol", "tcp"),
        )

        self.max_concurrent_commands = kwargs.get(
            "max_concurrent_commands",
            getattr(settings, "LISTENER_CONNECTION", {}).get(
                "max_concurrent_commands", 10
            ),
        )

        # When zmq_socket kwarg is not None, use this one instead of creating
        # a new one.
        self.zmq_socket = kwargs.get("zmq_socket")

        self._listener_protocol: Optional[ListenerProtocol] = None

        # Running coordination.
        self._should_stop: Optional[asyncio.Event] = None
        self._runner_future: Optional[asyncio.Future] = None
        self._channels_listener: Optional[asyncio.Future] = None
        self._communicating_future: Optional[asyncio.Future] = None
        self._heartbeat_future: Optional[asyncio.Future] = None
        self._entity_search_future: Optional[asyncio.Future] = None
        self._entity_search_metrics_future: Optional[asyncio.Future] = None

    @property
    def should_stop(self):
        """Return should stop event.

        Use lazy instantiation to avoid creation event loop on init.
        """
        if self._should_stop is None:
            self._should_stop = asyncio.Event()
        return self._should_stop

    @property
    def hosts(self):
        """Get hosts to bind on."""
        return self._hosts

    @hosts.setter
    def hosts(self, hosts: dict):
        """Set the hosts to bind on."""
        self._hosts = list(hosts.values())

    @property
    def listener_protocol(self) -> ListenerProtocol:
        """Return the listener protocol object.

        Used to lazy create object when property is accessed.
        """
        if self._listener_protocol is None:
            self._listener_protocol = ListenerProtocol(
                self.hosts,
                self.port,
                self.protocol,
                self.zmq_socket,
                self.max_concurrent_commands,
            )
        return self._listener_protocol

    async def channels_listener(self):
        """Listen for terminate command and forward it to worker."""
        # Use different channel name when running tests.
        if is_testing():
            redis_prefix = getattr(settings, "FLOW_MANAGER", {}).get("REDIS_PREFIX", "")
            LISTENER_CONTROL_CHANNEL = "{}.listener".format(redis_prefix)  # noqa: F811

        logger.debug("Listener for terminate on channel %s", LISTENER_CONTROL_CHANNEL)
        channel_layer = get_channel_layer()
        while True:
            message = await channel_layer.receive(LISTENER_CONTROL_CHANNEL)
            message_type, peer_identity = message.get("type"), message.get("identity")
            if message_type == "terminate" and peer_identity is not None:
                logger.debug("Terminating peer '%s'.", peer_identity)
                await self.listener_protocol._message_processor.terminate(peer_identity)
            else:
                logger.error(__("Received unknown channels message '{}'.", message))

    async def __aenter__(self):
        """On entering a context, start the listener thread."""
        loop = asyncio.get_event_loop()
        loop.set_exception_handler(handle_exceptions)
        self._should_stop = None
        self._runner_future = asyncio.ensure_future(self.run())
        self._channels_listener = asyncio.ensure_future(self.channels_listener())
        self._heartbeat_future = asyncio.ensure_future(
            self.listener_protocol.heartbeat_task()
        )
        # The setting None disables the rebuilds, for example in tests that
        # rebuild explicitly.
        self._entity_search_future = None
        entity_search_interval = getattr(settings, "LISTENER_ENTITY_SEARCH_INTERVAL", 5)
        if entity_search_interval is not None:
            self._entity_search_future = asyncio.ensure_future(
                self.listener_protocol.entity_search_task(entity_search_interval)
            )
        self._entity_search_metrics_future = None
        if metrics_reporter.enabled:
            self._entity_search_metrics_future = asyncio.ensure_future(
                self.listener_protocol.entity_search_queue_metrics_task(
                    METRICS_EXPORT_INTERVAL / 1000
                )
            )
        return self

    async def __aexit__(self, typ, value, trace):
        """On exiting a context, kill the listener and wait for it.

        .. note::

            Exceptions are all propagated.
        """
        logger.debug("Listener exiting context.")
        assert self._runner_future is not None
        assert self._channels_listener is not None
        assert self._heartbeat_future is not None
        self._channels_listener.cancel()
        self._heartbeat_future.cancel()
        if self._entity_search_future is not None:
            self._entity_search_future.cancel()
        if self._entity_search_metrics_future is not None:
            self._entity_search_metrics_future.cancel()
        self.terminate()
        logger.debug("Awaiting runner future.")
        await asyncio.gather(self._runner_future)
        self._listener_protocol = None
        logger.debug("Listener exited context.")

    def terminate(self):
        """Stop the standalone manager."""
        logger.info(__("Terminating Resolwe listener."))
        self.should_stop.set()

    async def run(self):
        """Run the main listener run loop.

        Doesn't return until :meth:`terminate` is called.
        """
        logger.info(
            __(
                f"Starting Resolwe listener on  '{self.protocol}://{self.hosts}:{self.port}'."
            )
        )
        # Make sure the command handlers can not block on the database
        # indefinitely. This is done here and not on the instantiation, since
        # a listener instance is created on the import of the managers package
        # in every process, but only the listener process runs it.
        enable_database_timeouts()
        communicator_future = asyncio.ensure_future(
            self.listener_protocol.communicate()
        )
        await self.should_stop.wait()
        self.listener_protocol.stop_communicate()
        await communicator_future
        logger.info(
            __(
                f"Stoping Resolwe listener on  '{self.protocol}://{self.hosts}:{self.port}'."
            )
        )
