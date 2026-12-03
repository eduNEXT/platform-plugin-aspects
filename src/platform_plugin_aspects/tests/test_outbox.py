"""
Tests for sending the outbox to ClickHouse.
"""

import csv
import io
import logging
import uuid
from datetime import datetime, timezone
from unittest.mock import patch

import responses
from django.contrib.auth import get_user_model
from django.db import models
from django.test import TestCase, override_settings
from django_mock_queries.query import MockSet

from platform_plugin_aspects.models import SinkOutbox
from platform_plugin_aspects.outbox import drain_outbox
from platform_plugin_aspects.sinks import CourseEnrollmentSink
from platform_plugin_aspects.sinks.serializers import CourseEnrollmentSerializer
from test_utils.helpers import (
    add_outbox_row,
    clickhouse_insert_params,
    outbox_row_ids,
)

User = get_user_model()

CLICKHOUSE_URL = "https://foo.bar/"
DUMP_ID = uuid.UUID("5d5b8a3e-2a43-4b8f-9d0e-6a0c1f6f2b11")
NOW = datetime(2026, 2, 1, 8, 0, 0, tzinfo=timezone.utc)


class FakeCourseEnrollment(models.Model):
    """
    Stand-in for the platform's CourseEnrollment model, which is not installed in tests.
    """

    user = models.ForeignKey(User, on_delete=models.DO_NOTHING)
    course_id = models.CharField(max_length=255)
    created = models.DateTimeField()
    is_active = models.BooleanField()
    mode = models.CharField(max_length=100)

    class Meta:
        """Unmanaged: instances are only built in memory."""

        app_label = "platform_plugin_aspects"
        managed = False


def make_enrollment(enrollment_id, username, is_active=True, mode="audit"):
    """
    Build an in-memory enrollment.
    """
    return FakeCourseEnrollment(
        id=enrollment_id,
        user=User(id=enrollment_id + 1000, username=username),
        course_id="course-v1:org+course+run",
        created=datetime(2024, 5, 6, 7, 8, 9, tzinfo=timezone.utc),
        is_active=is_active,
        mode=mode,
    )


def outbox_time(minute, microsecond=0):
    """
    Return the creation time of an outbox row: 2026-01-15 at 10:<minute> UTC.
    """
    return datetime(2026, 1, 15, 10, minute, 0, microsecond, tzinfo=timezone.utc)


def mock_any_insert():
    """
    Mock any request to ClickHouse, to check that none is made.
    """
    return responses.post(CLICKHOUSE_URL)


def mock_enrollment_insert():
    """
    Mock a successful insert into the course_enrollment table of ClickHouse.
    """
    return responses.post(
        CLICKHOUSE_URL,
        match=[
            responses.matchers.query_param_matcher(
                clickhouse_insert_params("course_enrollment")
            )
        ],
    )


def csv_rows(call):
    """
    Return the CSV rows of a ClickHouse insert request.
    """
    return list(csv.reader(io.StringIO(call.request.body.decode("utf-8"))))


def sent_ids(call):
    """
    Return the enrollment ids sent in a ClickHouse insert request.
    """
    return [row[0] for row in csv_rows(call)]


@override_settings(
    EVENT_SINK_CLICKHOUSE_MODEL_CONFIG={
        "course_enrollment": {"module": "django.contrib.auth.models", "model": "User"},
    },
    EVENT_SINK_CLICKHOUSE_COURSE_ENROLLMENT_ENABLED=True,
)
@patch("platform_plugin_aspects.sinks.serializers.timezone.now", return_value=NOW)
@patch("platform_plugin_aspects.sinks.serializers.uuid.uuid4", return_value=DUMP_ID)
@patch.object(CourseEnrollmentSerializer.Meta, "model", FakeCourseEnrollment)
class DrainOutboxTestCase(TestCase):
    """
    Test sending the course enrollment outbox to ClickHouse.
    """

    def setUp(self):
        self.enrollments = {
            42: make_enrollment(42, "learner42"),
            57: make_enrollment(57, "learner57", is_active=False, mode="verified"),
            63: make_enrollment(63, "learner63"),
        }
        queryset_patcher = patch.object(
            CourseEnrollmentSink,
            "get_queryset",
            return_value=MockSet(*self.enrollments.values()),
        )
        queryset_patcher.start()
        self.addCleanup(queryset_patcher.stop)

    def assert_sent(self, insert, *batches):
        """
        Assert that ClickHouse got one insert per batch, each with the given enrollment ids.
        """
        self.assertEqual(insert.call_count, len(batches))
        for call, ids in zip(insert.calls, batches):
            self.assertCountEqual(sent_ids(call), ids)

    @responses.activate
    def test_sends_rows_with_the_current_sink_format(self, *_mocks):
        """
        Test that an outbox row is sent with the same columns and formats as the current sink.
        """
        insert = mock_enrollment_insert()
        add_outbox_row("42", outbox_time(30, microsecond=123456))

        drain_outbox(batch_size=1000)

        self.assert_sent(insert, ["42"])
        row = csv_rows(insert.calls[0])[0]
        self.assertEqual(len(row), 9)
        self.assertEqual(row[1], "course-v1:org+course+run")
        self.assertEqual(row[3], "True")
        self.assertEqual(row[4], "audit")
        self.assertEqual(row[5], "learner42")
        self.assertEqual(row[6], "1042")
        self.assertEqual(row[7], "5d5b8a3e-2a43-4b8f-9d0e-6a0c1f6f2b11")
        self.assertEqual(row[8], "2026-01-15 10:30:00.123456+00:00")

    @responses.activate
    def test_deduplicates_and_deletes_confirmed_rows(self, *_mocks):
        """
        Test that rows of the same enrollment are sent once, with the latest outbox time, and are all deleted.
        """
        insert = mock_enrollment_insert()
        add_outbox_row("42", outbox_time(0))
        add_outbox_row("57", outbox_time(1))
        add_outbox_row("42", outbox_time(3))

        sent = drain_outbox(batch_size=1000)

        self.assert_sent(insert, ["42", "57"])
        rows = {row[0]: row for row in csv_rows(insert.calls[0])}
        self.assertEqual(rows["42"][8], "2026-01-15 10:03:00+00:00")
        self.assertEqual(rows["57"][8], "2026-01-15 10:01:00+00:00")
        self.assertEqual(rows["57"][3], "False")
        self.assertEqual(rows["57"][4], "verified")
        self.assertEqual(SinkOutbox.objects.count(), 0)
        self.assertEqual(sent, 3)

    @responses.activate
    def test_sends_one_insert_per_batch(self, *_mocks):
        """
        Test that the outbox is read in batches of the given size, with one insert per batch.
        """
        insert = mock_enrollment_insert()
        add_outbox_row("42", outbox_time(0))
        add_outbox_row("57", outbox_time(1))
        add_outbox_row("63", outbox_time(2))

        sent = drain_outbox(batch_size=2)

        self.assert_sent(insert, ["42", "57"], ["63"])
        self.assertEqual(SinkOutbox.objects.count(), 0)
        self.assertEqual(sent, 3)

    @responses.activate
    def test_skips_inactive_rows(self, *_mocks):
        """
        Test that inactive outbox rows are neither sent nor deleted.
        """
        insert = mock_enrollment_insert()
        add_outbox_row("42", outbox_time(0))
        inactive = add_outbox_row("57", outbox_time(1), is_active=False)

        sent = drain_outbox(batch_size=1000)

        self.assert_sent(insert, ["42"])
        self.assertEqual(outbox_row_ids(), [inactive.pk])
        self.assertEqual(sent, 1)

    @responses.activate
    def test_only_processes_the_given_sink(self, *_mocks):
        """
        Test that, when a sink is given, rows of other sinks are left untouched.
        """
        insert = mock_enrollment_insert()
        add_outbox_row("42", outbox_time(0))
        other = add_outbox_row(
            "9",
            outbox_time(1),
            sink="user_profile",
        )

        sent = drain_outbox(sink_model="course_enrollment", batch_size=1000)

        self.assert_sent(insert, ["42"])
        self.assertEqual(outbox_row_ids(), [other.pk])
        self.assertEqual(sent, 1)

    @responses.activate
    def test_empty_outbox_sends_nothing(self, *_mocks):
        """
        Test that an empty outbox makes no request to ClickHouse.
        """
        insert = mock_any_insert()

        sent = drain_outbox(batch_size=1000)

        self.assert_sent(insert)
        self.assertEqual(sent, 0)

    @responses.activate
    def test_backfill_dump_keeps_current_time(self, *_mocks):
        """
        Test that the existing batch dump (used by the backfill command) still stamps rows with the current time.
        """
        insert = mock_enrollment_insert()

        CourseEnrollmentSink(None, logging.getLogger(__name__)).dump(
            [self.enrollments[42], self.enrollments[63]], many=True
        )

        self.assert_sent(insert, ["42", "63"])
        self.assertEqual(
            [row[8] for row in csv_rows(insert.calls[0])],
            ["2026-02-01 08:00:00+00:00", "2026-02-01 08:00:00+00:00"],
        )
