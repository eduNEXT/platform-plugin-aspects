"""
Tests for the tasks module.
"""

import unittest
from unittest.mock import MagicMock, patch

from django.test import TestCase

from platform_plugin_aspects.tasks import (
    dump_data_to_clickhouse,
    send_outbox_to_clickhouse,
)
from test_utils.helpers import add_outbox_row, outbox_row_ids


class TestTasks(unittest.TestCase):
    """
    Test cases for tasks.
    """

    @patch("platform_plugin_aspects.tasks.import_module")
    @patch("platform_plugin_aspects.tasks.celery_log")
    def test_dump_data_to_clickhouse(self, mock_celery_log, mock_import_module):
        # Mock the required objects and methods
        mock_Sink_class = MagicMock()
        mock_Sink_instance = mock_Sink_class.return_value
        mock_Sink_instance.dump.return_value = None
        mock_import_module.return_value = MagicMock(**{"sink_name": mock_Sink_class})

        # Call the function
        dump_data_to_clickhouse(
            "sink_module",
            "sink_name",
            "object_id",
            connection_overrides={"param": "value"},
        )

        # Assertions
        mock_import_module.assert_called_once_with("sink_module")
        mock_Sink_class.assert_called_once_with(
            connection_overrides={"param": "value"}, log=mock_celery_log
        )
        mock_Sink_instance.dump.assert_called_once_with("object_id")

    @patch("platform_plugin_aspects.tasks.import_module")
    def test_dump_data_to_clickhouse_disabled_sink(self, mock_import_module):
        # Mock the required objects and methods
        mock_Sink_class = MagicMock()
        mock_Sink_class.is_enabled.return_value = False
        mock_Sink_instance = mock_Sink_class.return_value
        mock_Sink_instance.dump.return_value = None
        mock_import_module.return_value = MagicMock(**{"sink_name": mock_Sink_class})

        dump_data_to_clickhouse(
            "sink_module",
            "sink_name",
            "object_id",
            connection_overrides={"param": "value"},
        )

        # Assertions
        mock_import_module.assert_called_once_with("sink_module")
        mock_Sink_class.assert_not_called()
        mock_Sink_instance.dump.assert_not_called()


class SendOutboxToClickHouseTestCase(TestCase):
    """
    Test the task queued by the outbox admin "Send now" action.
    """

    @patch("platform_plugin_aspects.tasks.send_outbox", return_value=2)
    def test_sends_the_given_rows_including_inactive(self, mock_send_outbox):
        """
        Test that the task sends the given rows, inactive ones included, with the shared send function.
        """
        active = add_outbox_row("42")
        inactive = add_outbox_row("57", is_active=False)
        add_outbox_row("63")

        sent = send_outbox_to_clickhouse([active.pk, inactive.pk])

        self.assertEqual(sent, 2)
        self.assertEqual(
            outbox_row_ids(mock_send_outbox.call_args.args[0]), [active.pk, inactive.pk]
        )

    @patch("platform_plugin_aspects.tasks.send_outbox", return_value=0)
    def test_ignores_rows_already_sent(self, mock_send_outbox):
        """
        Test that ids of rows that are no longer in the outbox are ignored.
        """
        row = add_outbox_row("42")

        send_outbox_to_clickhouse([row.pk, row.pk + 1000])

        self.assertEqual(outbox_row_ids(mock_send_outbox.call_args.args[0]), [row.pk])
