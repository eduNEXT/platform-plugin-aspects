"""
Tests for the drain_outbox_to_clickhouse management command.
"""

from unittest.mock import patch

import requests
from django.core.management import CommandError, call_command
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

    @patch(
        f"{COMMAND_MODULE}.drain_outbox",
        side_effect=requests.exceptions.ConnectionError("ClickHouse is down"),
    )
    def test_fails_when_clickhouse_fails(self, _mock_drain_outbox):
        """
        Test that the command exits with an error when ClickHouse fails.
        """
        with self.assertRaises(CommandError):
            call_command("drain_outbox_to_clickhouse")

    @patch(f"{COMMAND_MODULE}.drain_outbox", side_effect=ValueError("bad id"))
    def test_other_errors_are_not_reported_as_clickhouse_failures(
        self, _mock_drain_outbox
    ):
        """
        Test that an error that does not come from ClickHouse is raised as is.
        """
        with self.assertRaises(ValueError):
            call_command("drain_outbox_to_clickhouse")
