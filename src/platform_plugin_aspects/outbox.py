"""
Send the pending changes stored in the outbox to ClickHouse.

The signal receivers of the sinks that use the outbox write one SinkOutbox row
per change. The functions here read those rows in batches, serialize the current
state of each record with the sink's serializer, send one insert per batch and
delete the rows that ClickHouse confirmed.

Failures stay in the outbox with their attempt count, last error and time of the
last attempt:
- a ClickHouse error marks every row sent in the failed insert and is raised again, which stops the run;
- a record that no longer exists deactivates its rows, so they are not retried;
- a record that fails to serialize marks its rows and the rest of the batch is still sent.
"""

import logging

import requests
from django.db.models import F
from django.utils import timezone

from platform_plugin_aspects.models import SinkOutbox
from platform_plugin_aspects.sinks.base_sink import ModelBaseSink
from platform_plugin_aspects.sinks.serializers import TIME_LAST_DUMPED_CONTEXT_KEY

log = logging.getLogger(__name__)

DEFAULT_BATCH_SIZE = 1000
LAST_ERROR_MAX_LENGTH = 2000


def drain_outbox(sink_model=None, batch_size=DEFAULT_BATCH_SIZE):
    """
    Send the active outbox rows to ClickHouse with `send_outbox`, which documents the arguments and errors.
    """
    return send_outbox(
        SinkOutbox.objects.filter(is_active=True),
        sink_model=sink_model,
        batch_size=batch_size,
    )


def send_outbox(outbox_rows, sink_model=None, batch_size=DEFAULT_BATCH_SIZE):
    """
    Send the given outbox rows to ClickHouse and delete the ones it confirmed.

    Rows are read per sink in batches of `batch_size` rows, with one insert per batch.
    Several rows of the same record are sent once, with the current state of the
    record and the latest outbox time as time_last_dumped. Rows of unknown or
    disabled sinks are left untouched.

    Arguments:
        outbox_rows: queryset of the SinkOutbox rows to send.
        sink_model: model name of the sink to process; all sinks of `outbox_rows` if None.
        batch_size: number of outbox rows read and sent per insert.

    Returns:
        The number of outbox rows sent and deleted.

    Raises:
        The ClickHouse error of the first batch that could not be sent, after
        recording it on the rows of that batch.
    """
    if sink_model:
        sink_models = [sink_model]
    else:
        sink_models = sorted(set(outbox_rows.values_list("sink", flat=True)))

    sent_row_count = 0
    for Sink in _get_enabled_sinks(sink_models):
        sent_row_count += _send_in_batches(
            Sink, outbox_rows.filter(sink=Sink.model), batch_size
        )
    return sent_row_count


def _send_in_batches(Sink, sink_outbox_rows, batch_size):
    """
    Send the outbox rows of one enabled sink, one insert per batch of `batch_size` rows.
    """
    sent_row_count = 0
    # Each row is read once per call: rows that stay in the outbox are left
    # for the next call instead of being read again in this one.
    last_id = 0
    while True:
        batch = list(
            sink_outbox_rows.filter(id__gt=last_id).order_by("id")[:batch_size]
        )
        if not batch:
            return sent_row_count
        last_id = batch[-1].id
        sent_row_count += _send_batch(Sink, batch)


def _get_enabled_sinks(sink_models):
    """
    Return the sink classes of `sink_models` that exist and are enabled; log the others.
    """
    enabled_sinks = []
    for sink_model in sink_models:
        Sink = ModelBaseSink.get_sink_by_model_name(sink_model)
        if Sink is None:
            log.warning(
                f"Outbox rows for unknown sink {sink_model} were left in the outbox"
            )
        elif not Sink.is_enabled():
            log.info(
                f"Sink {sink_model} is not enabled, its outbox rows were left untouched"
            )
        else:
            enabled_sinks.append(Sink)
    return enabled_sinks


def _send_batch(Sink, batch):
    """
    Send a batch of outbox rows of one enabled sink as a single insert.
    """
    sink = Sink(connection_overrides=None, log=log)

    rows_by_object_id = {}
    for row in batch:
        rows_by_object_id.setdefault(row.object_id, []).append(row)
    time_last_dumped_by_id = {
        object_id: max(row.created for row in object_rows)
        for object_id, object_rows in rows_by_object_id.items()
    }

    records = list(
        sink.get_queryset().filter(
            pk__in=[sink.pk_format(object_id) for object_id in rows_by_object_id]
        )
    )
    found_ids = {str(record.pk) for record in records}

    # A record that no longer exists only deactivates its upsert rows: a delete row
    # does not need its record to be sent.
    for object_id, object_rows in rows_by_object_id.items():
        rows_without_record = [
            row
            for row in object_rows
            if row.operation == SinkOutbox.OPERATION_UPSERT
            and object_id not in found_ids
        ]
        if rows_without_record:
            _record_failure(
                rows_without_record,
                f"{sink.name} record {object_id} does not exist",
                deactivate=True,
            )

    serialized, errors_by_id = _serialize(
        sink, records, {TIME_LAST_DUMPED_CONTEXT_KEY: time_last_dumped_by_id}
    )
    for object_id, error in errors_by_id.items():
        _record_failure(rows_by_object_id[object_id], error)

    if not serialized:
        return 0

    sent_record_ids = [str(item[sink.unique_key]) for item in serialized]
    sent_outbox_rows = [
        row for object_id in sent_record_ids for row in rows_by_object_id[object_id]
    ]
    try:
        sink.send_item_and_log(sent_record_ids, serialized, many=True)
    except requests.exceptions.RequestException as error:
        _record_failure(sent_outbox_rows, error)
        raise

    _select_by_id(sent_outbox_rows).delete()
    log.info(
        f"Sent {len(serialized)} {sink.name} records ({len(sent_outbox_rows)} outbox rows)"
    )
    return len(sent_outbox_rows)


def _serialize(sink, records, context):
    """
    Serialize the records, isolating the ones that fail.

    Returns:
        The list of serialized records and a dict of the errors by record id.
    """
    Serializer = sink.get_serializer()
    try:
        return list(Serializer(records, many=True, context=context).data), {}
    except Exception:  # pylint: disable=broad-exception-caught
        log.warning(
            f"Serializing a batch of {sink.name} failed, retrying record by record"
        )

    serialized = []
    errors_by_id = {}
    for record in records:
        try:
            serialized.append(Serializer(record, context=context).data)
        except Exception as error:  # pylint: disable=broad-exception-caught
            log.exception(f"Serializing {sink.name} {record.pk} failed")
            errors_by_id[str(record.pk)] = error
    return serialized, errors_by_id


def _record_failure(rows, error, deactivate=False):
    """
    Record a failed attempt on the given outbox rows.
    """
    changes = {
        "attempts": F("attempts") + 1,
        "last_error": str(error)[:LAST_ERROR_MAX_LENGTH],
        "last_attempt_at": timezone.now(),
    }
    if deactivate:
        changes["is_active"] = False
    _select_by_id(rows).update(**changes)


def _select_by_id(rows):
    """
    Return a queryset that selects the given outbox rows again by their exact ids.
    """
    return SinkOutbox.objects.filter(id__in=[row.id for row in rows])
