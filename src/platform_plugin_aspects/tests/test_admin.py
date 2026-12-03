"""
Tests for the outbox Django admin.
"""

from unittest.mock import patch

from django.contrib.admin.sites import AdminSite
from django.test import RequestFactory, TestCase

from platform_plugin_aspects.admin import SinkOutboxAdmin
from platform_plugin_aspects.models import SinkOutbox
from test_utils.helpers import add_outbox_row

MISSING_RECORD_ERROR = "course_enrollment record 57 does not exist"


class SinkOutboxAdminTestCase(TestCase):
    """
    Test the outbox admin and its actions.
    """

    def setUp(self):
        self.admin = SinkOutboxAdmin(SinkOutbox, AdminSite())
        self.request = RequestFactory().post("/")
        self.active = add_outbox_row("42", attempts=2)
        self.failed = add_outbox_row(
            "57",
            attempts=3,
            last_error=MISSING_RECORD_ERROR,
            is_active=False,
        )
        self.other = add_outbox_row("63")
        message_patcher = patch.object(SinkOutboxAdmin, "message_user")
        self.message_user = message_patcher.start()
        self.addCleanup(message_patcher.stop)

    def selected(self, *object_ids):
        """
        Return the queryset of the rows selected in the admin, by object id.
        """
        return SinkOutbox.objects.filter(object_id__in=object_ids)

    def test_is_read_only(self):
        """
        Test that outbox rows cannot be added or edited from the admin.
        """
        self.assertFalse(self.admin.has_add_permission(self.request))
        self.assertFalse(self.admin.has_change_permission(self.request, self.active))

    def test_list_columns_filters_and_search(self):
        """
        Test that the outbox list shows the outbox columns, with filters and search by object id.
        """
        self.assertEqual(
            self.admin.list_display,
            (
                "id",
                "sink",
                "object_id",
                "operation",
                "is_active",
                "attempts",
                "short_last_error",
                "created",
                "last_attempt_at",
            ),
        )
        self.assertEqual(self.admin.list_filter, ("sink", "is_active", "operation"))
        self.assertEqual(self.admin.search_fields, ("object_id",))

    def test_rows_cannot_be_deleted(self):
        """
        Test that pending changes cannot be deleted from the admin without being sent.
        """
        self.assertFalse(self.admin.has_delete_permission(self.request, self.active))

    @patch("platform_plugin_aspects.admin.send_outbox_to_clickhouse")
    def test_send_now_queues_one_task_with_the_selected_rows(self, mock_task):
        """
        Test that "Send now" queues a single task with the ids of every selected row, inactive ones included.
        """
        self.admin.send_now(self.request, self.selected("42", "57"))

        mock_task.delay.assert_called_once_with(
            sorted([self.active.pk, self.failed.pk])
        )
        message = self.message_user.call_args.args[1]
        self.assertIn("2", message)
        self.assertEqual(SinkOutbox.objects.count(), 3)

    def test_activate_keeps_attempts(self):
        """
        Test that "Activate" activates the selected rows without resetting their attempts or error.
        """
        self.admin.activate(self.request, self.selected("57"))

        self.failed.refresh_from_db()
        self.assertTrue(self.failed.is_active)
        self.assertEqual(self.failed.attempts, 3)
        self.assertEqual(self.failed.last_error, MISSING_RECORD_ERROR)

    def test_deactivate_keeps_attempts(self):
        """
        Test that "Deactivate" deactivates only the selected rows without changing their attempts.
        """
        self.admin.deactivate(self.request, self.selected("42"))

        self.active.refresh_from_db()
        self.assertFalse(self.active.is_active)
        self.assertEqual(self.active.attempts, 2)
        self.other.refresh_from_db()
        self.assertTrue(self.other.is_active)
