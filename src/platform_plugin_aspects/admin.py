"""
Django admin for the outbox of the ClickHouse data sinks.
"""

from django.contrib import admin, messages
from django.template.defaultfilters import truncatechars

from platform_plugin_aspects.models import SinkOutbox
from platform_plugin_aspects.tasks import send_outbox_to_clickhouse

SHORT_LAST_ERROR_LENGTH = 80


@admin.register(SinkOutbox)
class SinkOutboxAdmin(admin.ModelAdmin):
    """
    Read-only view of the outbox, with actions to send, activate or deactivate rows.
    """

    list_display = (
        "id",
        "sink",
        "object_id",
        "operation",
        "is_active",
        "attempts",
        "short_last_error",
        "created",
        "last_attempt_at",
    )
    list_filter = ("sink", "is_active", "operation")
    search_fields = ("object_id",)
    actions = ("send_now", "activate", "deactivate")

    def has_add_permission(self, request):
        """
        Outbox rows are only written by the sink receivers.
        """
        return False

    def has_change_permission(self, request, obj=None):
        """
        Outbox rows are not edited; use the actions instead.
        """
        return False

    def has_delete_permission(self, request, obj=None):
        """
        Pending changes are not deleted by hand, so none is lost without being sent.
        """
        return False

    @admin.display(description="Last error")
    def short_last_error(self, obj):
        """
        Return the last error shortened for the list.
        """
        return (
            truncatechars(obj.last_error, SHORT_LAST_ERROR_LENGTH)
            if obj.last_error
            else ""
        )

    @admin.action(description="Send now")
    def send_now(self, request, queryset):
        """
        Queue one task that sends the selected rows to ClickHouse, inactive ones included.
        """
        row_ids = sorted(queryset.values_list("id", flat=True))
        send_outbox_to_clickhouse.delay(row_ids)
        self.message_user(
            request,
            f"{len(row_ids)} outbox rows queued for sending to ClickHouse.",
            messages.SUCCESS,
        )

    @admin.action(description="Activate")
    def activate(self, request, queryset):
        """
        Activate the selected rows, keeping their attempts and last error.
        """
        self._set_active(request, queryset, True)

    @admin.action(description="Deactivate")
    def deactivate(self, request, queryset):
        """
        Deactivate the selected rows, keeping their attempts and last error.
        """
        self._set_active(request, queryset, False)

    def _set_active(self, request, queryset, is_active):
        """
        Set is_active on the selected rows and report how many changed.
        """
        updated = queryset.update(is_active=is_active)
        state = "activated" if is_active else "deactivated"
        self.message_user(request, f"{updated} outbox rows {state}.", messages.SUCCESS)
