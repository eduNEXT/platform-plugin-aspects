"""
Database models for platform_plugin_aspects.
"""

from django.db import models


class SinkOutbox(models.Model):
    """
    Pending change of a record that a data sink must send to ClickHouse.

    Signal receivers write one row per change, in the same transaction as the
    change itself.

    .. no_pii:
    """

    OPERATION_UPSERT = "upsert"
    OPERATION_DELETE = "delete"
    OPERATION_CHOICES = [
        (OPERATION_UPSERT, "Upsert"),
        (OPERATION_DELETE, "Delete"),
    ]

    id = models.BigAutoField(primary_key=True)
    sink = models.CharField(max_length=255)
    object_id = models.CharField(max_length=255)
    operation = models.CharField(
        max_length=16, choices=OPERATION_CHOICES, default=OPERATION_UPSERT
    )
    created = models.DateTimeField(auto_now_add=True)
    attempts = models.PositiveIntegerField(default=0)
    last_error = models.TextField(null=True, blank=True)
    last_attempt_at = models.DateTimeField(null=True, blank=True)
    is_active = models.BooleanField(default=True)

    class Meta:
        """Meta class for SinkOutbox."""

        indexes = [
            models.Index(
                fields=["sink", "is_active", "id"],
                name="sinkoutbox_sink_active_id_idx",
            ),
        ]

    def __str__(self):
        """Return a readable description of the pending change."""
        return f"{self.sink} {self.operation} {self.object_id}"
