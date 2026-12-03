"""
Tests for the drain_outbox_to_clickhouse management command.
"""

from unittest.mock import patch

from django.core.management import call_command
from django.test import TestCase

COMMAND_MODULE = (
    "platform_plugin_aspects.management.commands.drain_outbox_to_clickhouse"
)


class DrainOutboxCommandTestCase(TestCase):
    """
    Test that the command delegates to the shared outbox send function.
    """

    @patch(f"{COMMAND_MODULE}.drain_outbox", return_value=0)
    def test_with_options(self, mock_drain_outbox):
        """
        Test that the command drains the outbox once with the given sink and batch size.
        """
        call_command(
            "drain_outbox_to_clickhouse",
            "--batch_size",
            "50",
            "--sink",
            "course_enrollment",
        )

        mock_drain_outbox.assert_called_once_with(
            sink_model="course_enrollment", batch_size=50
        )

    @patch(f"{COMMAND_MODULE}.drain_outbox", return_value=0)
    def test_with_defaults(self, mock_drain_outbox):
        """
        Test that without options the command drains every sink with batches of 1000 rows.
        """
        call_command("drain_outbox_to_clickhouse")

        mock_drain_outbox.assert_called_once_with(sink_model=None, batch_size=1000)
