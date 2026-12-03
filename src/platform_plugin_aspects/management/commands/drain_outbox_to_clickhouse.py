"""
Management command that sends the pending changes stored in the outbox to ClickHouse.

Example usages:

    # Send every pending change, then exit.
    python manage.py lms drain_outbox_to_clickhouse

    # Send only the course enrollment changes, 500 outbox rows per insert.
    python manage.py lms drain_outbox_to_clickhouse --sink course_enrollment --batch_size 500
"""

import logging

import requests
from django.core.management.base import BaseCommand, CommandError

from platform_plugin_aspects.outbox import DEFAULT_BATCH_SIZE, drain_outbox

log = logging.getLogger(__name__)


class Command(BaseCommand):
    """
    Send the outbox to ClickHouse once and exit.

    The command does not repeat itself: running it periodically is the job of the
    infrastructure (e.g. a Kubernetes CronJob).
    """

    help = "Send the pending changes stored in the outbox to ClickHouse."

    def add_arguments(self, parser):
        parser.add_argument(
            "--batch_size",
            type=int,
            default=DEFAULT_BATCH_SIZE,
            help="Number of outbox rows read and sent per insert.",
        )
        parser.add_argument(
            "--sink",
            default=None,
            help="Model name of the sink to process (e.g. course_enrollment). All sinks by default.",
        )

    def handle(self, *args, **options):
        try:
            sent_row_count = drain_outbox(
                sink_model=options["sink"], batch_size=options["batch_size"]
            )
        except requests.exceptions.RequestException as error:
            raise CommandError(
                f"Sending the outbox to ClickHouse failed: {error}"
            ) from error
        log.info(f"Sent {sent_row_count} outbox rows to ClickHouse")
