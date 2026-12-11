from datetime import date, datetime, timedelta
from unittest.mock import MagicMock, Mock

import pytz

from amiadapters.demo_data import (
    DemoAgency,
    DemoDataExtender,
    days_to_copy,
)
from test.base_test_case import BaseTestCase

AGENCY = DemoAgency(org_id="DEMO", base_year=2025, timezone="America/Los_Angeles")

# 2026-12-12 09:00 UTC is 01:00 Pacific on 2026-12-12
NOW = datetime(2026, 12, 12, 9, 0, tzinfo=pytz.utc)


class TestDaysToCopy(BaseTestCase):

    def test_nothing_when_loaded_through_yesterday(self):
        self.assertEqual([], days_to_copy(date(2026, 12, 11), date(2026, 12, 12)))

    def test_one_day(self):
        self.assertEqual(
            [(date(2026, 12, 11), date(2026, 12, 11))],
            days_to_copy(date(2026, 12, 10), date(2026, 12, 12)),
        )

    def test_missed_days_are_caught_up(self):
        self.assertEqual(
            [(date(2026, 12, 11), date(2026, 12, 15))],
            days_to_copy(date(2026, 12, 10), date(2026, 12, 16)),
        )

    def test_a_range_is_split_at_the_end_of_a_year(self):
        self.assertEqual(
            [
                (date(2026, 12, 30), date(2026, 12, 31)),
                (date(2027, 1, 1), date(2027, 1, 2)),
            ],
            days_to_copy(date(2026, 12, 29), date(2027, 1, 3)),
        )


class FakeCursor:
    """Answers each query by the first matching fragment, and records what was executed."""

    def __init__(self, answers):
        self.answers = answers
        self.executed = []
        self.description = [
            ("ORG_ID",),
            ("DEVICE_ID",),
            ("FLOWTIME",),
            ("INTERVAL_VALUE",),
        ]
        self.rowcount = 0
        self._next = None

    def execute(self, sql):
        self.executed.append(" ".join(sql.split()))
        self._next = None
        for fragment, answer in self.answers:
            if fragment in self.executed[-1]:
                if callable(answer):
                    answer = answer()
                if isinstance(answer, int):
                    self.rowcount = answer
                else:
                    self._next = answer
                break

    def fetchone(self):
        return self._next


def extender_with(cursor):
    sink = Mock()
    sink.readings_table = "ami_connect.readings"
    sink.detection_table = "wavelet.global_irrigation_detection"
    conn = Mock()
    conn.cursor.return_value = cursor
    sink.sink_config.connection.return_value = conn
    return DemoDataExtender(AGENCY, sink), sink


class TestCopyReadings(BaseTestCase):

    def test_copies_the_missing_days_from_the_base_year(self):
        cursor = FakeCursor(
            [
                ("select to_char(convert_timezone", ("2026-12-10",)),
                (
                    "select count(*) from ami_connect.readings where org_id = 'DEMO' and flowtime >= timestamp_tz_from_parts(2025",
                    (2000,),
                ),
                (
                    "select count(*) from ami_connect.readings where org_id = 'DEMO' and flowtime >=",
                    (0,),
                ),
                ("insert into", 2000),
            ]
        )
        extender, _ = extender_with(cursor)
        self.assertEqual("2026-12-11", extender.copy_readings(NOW))
        insert = [s for s in cursor.executed if s.startswith("insert into")][0]
        self.assertIn(
            "insert into ami_connect.readings (ORG_ID, DEVICE_ID, FLOWTIME, INTERVAL_VALUE) "
            "select ORG_ID, DEVICE_ID, dateadd('year', 1, flowtime), INTERVAL_VALUE",
            insert,
        )
        self.assertIn(
            "dateadd('year', 1, flowtime) >= timestamp_tz_from_parts(2026, 12, 11, 0, 0, 0, 0, 'America/Los_Angeles')",
            insert,
        )
        self.assertIn(
            "dateadd('year', 1, flowtime) < timestamp_tz_from_parts(2026, 12, 12, 0, 0, 0, 0, 'America/Los_Angeles')",
            insert,
        )
        self.assertIn("row_active_until is null", insert)
        self.assertIn("commit", cursor.executed)

    def test_nothing_to_do_when_loaded_through_yesterday(self):
        cursor = FakeCursor([("select to_char(convert_timezone", ("2026-12-11",))])
        extender, _ = extender_with(cursor)
        self.assertIsNone(extender.copy_readings(NOW))
        self.assertFalse(any(s.startswith("insert") for s in cursor.executed))

    def test_existing_readings_in_the_range_stop_the_copy(self):
        cursor = FakeCursor(
            [
                ("select to_char(convert_timezone", ("2026-12-10",)),
                (
                    "select count(*) from ami_connect.readings where org_id = 'DEMO' and flowtime >=",
                    (5,),
                ),
            ]
        )
        extender, _ = extender_with(cursor)
        with self.assertRaisesRegex(Exception, "already exist"):
            extender.copy_readings(NOW)
        self.assertFalse(any(s.startswith("insert") for s in cursor.executed))

    def test_a_short_insert_is_rolled_back(self):
        cursor = FakeCursor(
            [
                ("select to_char(convert_timezone", ("2026-12-10",)),
                (
                    "select count(*) from ami_connect.readings where org_id = 'DEMO' and flowtime >= timestamp_tz_from_parts(2025",
                    (2000,),
                ),
                (
                    "select count(*) from ami_connect.readings where org_id = 'DEMO' and flowtime >=",
                    (0,),
                ),
                ("insert into", 1999),
            ]
        )
        extender, _ = extender_with(cursor)
        with self.assertRaisesRegex(Exception, "expected 2000"):
            extender.copy_readings(NOW)
        self.assertIn("rollback", cursor.executed)
        self.assertNotIn("commit", cursor.executed)

    def test_no_recent_readings_is_an_error(self):
        cursor = FakeCursor([("select to_char(convert_timezone", (None,))])
        extender, _ = extender_with(cursor)
        with self.assertRaisesRegex(Exception, "by hand"):
            extender.copy_readings(NOW)


class TestDetectIrrigation(BaseTestCase):

    def test_recomputes_only_the_unclassified_days(self):
        cursor = FakeCursor(
            [
                ("with readings as", ("2026-12-10", "2026-12-11")),
                (
                    "call",
                    (
                        "irrigation recompute complete for DEMO: 0 rows deleted, 10 inserted",
                    ),
                ),
            ]
        )
        extender, _ = extender_with(cursor)
        extender.detect_irrigation(now=NOW)
        self.assertIn(
            "call wavelet.recompute_irrigation('DEMO', '2026-12-10'::date, '2026-12-12'::date, false)",
            cursor.executed,
        )

    def test_nothing_to_recompute(self):
        cursor = FakeCursor([("with readings as", (None, None))])
        extender, _ = extender_with(cursor)
        extender.detect_irrigation(now=NOW)
        self.assertFalse(any(s.startswith("call") for s in cursor.executed))

    def test_checks_the_last_week(self):
        cursor = FakeCursor([("with readings as", (None, None))])
        extender, _ = extender_with(cursor)
        extender.detect_irrigation(now=NOW)
        check = [s for s in cursor.executed if s.startswith("with readings as")][0]
        self.assertIn(
            "flowtime >= timestamp_tz_from_parts(2026, 12, 5, 0, 0, 0, 0, 'America/Los_Angeles')",
            check,
        )

    def test_checks_back_to_the_first_copied_day(self):
        cursor = FakeCursor([("with readings as", (None, None))])
        extender, _ = extender_with(cursor)
        extender.detect_irrigation("2026-11-20", now=NOW)
        check = [s for s in cursor.executed if s.startswith("with readings as")][0]
        self.assertIn(
            "flowtime >= timestamp_tz_from_parts(2026, 11, 20, 0, 0, 0, 0, 'America/Los_Angeles')",
            check,
        )

    def test_refuses_to_run_beside_the_detection_task(self):
        extender, _ = extender_with(FakeCursor([]))
        # 14:10 UTC in December is 06:10 Pacific
        with self.assertRaisesRegex(Exception, "06:00 Pacific"):
            extender.detect_irrigation(
                now=datetime(2026, 12, 12, 14, 10, tzinfo=pytz.utc)
            )

    def test_a_recompute_that_changed_nothing_fails(self):
        cursor = FakeCursor(
            [
                ("with readings as", ("2026-12-11", "2026-12-11")),
                (
                    "call",
                    (
                        "NOTHING CHANGED for DEMO: 3 detection rows of the range would be removed",
                    ),
                ),
            ]
        )
        extender, _ = extender_with(cursor)
        with self.assertRaisesRegex(Exception, "changed nothing"):
            extender.detect_irrigation(now=NOW)


class TestPostProcess(BaseTestCase):

    def test_the_window_is_the_last_30_days(self):
        extender, sink = extender_with(FakeCursor([]))
        extender.post_process("run", "2026-12-11", NOW)
        _, start, end = sink.exec_postprocessor.call_args.args
        self.assertEqual(datetime(2026, 12, 12, 9, 0), end)
        self.assertEqual(end - timedelta(days=30), start)

    def test_the_window_reaches_back_to_older_new_days(self):
        extender, sink = extender_with(FakeCursor([]))
        extender.post_process("run", "2026-10-01", NOW)
        _, start, _ = sink.exec_postprocessor.call_args.args
        self.assertEqual(datetime(2026, 10, 1), start)
