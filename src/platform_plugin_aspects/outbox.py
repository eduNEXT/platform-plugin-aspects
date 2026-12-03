"""
Send the pending changes stored in the outbox to ClickHouse.

The signal receivers of the sinks that use the outbox write one SinkOutbox row
per change. The functions here read those rows in batches, serialize the current
state of each record with the sink's serializer, send one insert per batch and
delete the rows that ClickHouse confirmed.
"""

import logging

from platform_plugin_aspects.models import SinkOutbox
from platform_plugin_aspects.sinks.base_sink import ModelBaseSink
from platform_plugin_aspects.sinks.serializers import TIME_LAST_DUMPED_CONTEXT_KEY

log = logging.getLogger(__name__)

DEFAULT_BATCH_SIZE = 1000


def drain_outbox(sink_model=None, batch_size=DEFAULT_BATCH_SIZE):
    """
    Send the active outbox rows to ClickHouse and delete the ones it confirmed.

    Rows are read per sink in batches of `batch_size` rows, with one insert per batch.
    Several rows of the same record are sent once, with the current state of the
    record and the latest outbox time as time_last_dumped. Rows of unknown sinks
    are left untouched.

    Arguments:
        sink_model: model name of the sink to process (e.g. "course_enrollment"); all sinks if None.
        batch_size: number of outbox rows read and sent per insert.

    Returns:
        The number of outbox rows sent and deleted.

    Raises:
        The ClickHouse error of the first batch that could not be sent.
    """
    active_rows = SinkOutbox.objects.filter(is_active=True)
    if sink_model:
        sink_models = [sink_model]
    else:
        sink_models = sorted(set(active_rows.values_list("sink", flat=True)))

    sent_row_count = 0
    for Sink in _get_known_sinks(sink_models):
        sent_row_count += _send_in_batches(
            Sink, active_rows.filter(sink=Sink.model), batch_size
        )
    return sent_row_count


def _send_in_batches(Sink, sink_outbox_rows, batch_size):
    """
    Send the outbox rows of one sink, one insert per batch of `batch_size` rows.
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


def _get_known_sinks(sink_models):
    """
    Return the sink classes of `sink_models` that exist; log the others.
    """
    known_sinks = []
    for sink_model in sink_models:
        Sink = ModelBaseSink.get_sink_by_model_name(sink_model)
        if Sink is None:
            log.warning(
                f"Outbox rows for unknown sink {sink_model} were left in the outbox"
            )
        else:
            known_sinks.append(Sink)
    return known_sinks


def _send_batch(Sink, batch):
    """
    Send a batch of outbox rows of one sink as a single insert.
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
    Serializer = sink.get_serializer()
    serialized = list(
        Serializer(
            records,
            many=True,
            context={TIME_LAST_DUMPED_CONTEXT_KEY: time_last_dumped_by_id},
        ).data
    )

    if not serialized:
        return 0

    sent_record_ids = [str(item[sink.unique_key]) for item in serialized]
    sent_outbox_rows = [
        row for object_id in sent_record_ids for row in rows_by_object_id[object_id]
    ]
    sink.send_item_and_log(sent_record_ids, serialized, many=True)

    SinkOutbox.objects.filter(id__in=[row.id for row in sent_outbox_rows]).delete()
    log.info(
        f"Sent {len(serialized)} {sink.name} records ({len(sent_outbox_rows)} outbox rows)"
    )
    return len(sent_outbox_rows)
