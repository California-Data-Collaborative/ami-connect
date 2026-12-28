from datetime import date, datetime, timedelta
from unittest.mock import Mock, call

import pytz

from amiadapters.demo_data import (
    MAX_CATCH_UP_DAYS,
    POST_PROCESS_DAYS,
    DemoAgency,
    DemoDataExtender,
    consecutive_ranges,
    days_to_copy,
    has_source_day,
)
from test.base_test_case import BaseTestCase

AGENCY = DemoAgency(org_id="DEMO", base_year=2025)

# 2026-12-12 09:00 UTC is 01:00 Pacific on 2026-12-12
NOW = datetime(2026, 12, 12, 9, 0, tzinfo=pytz.utc)

LAST_LOADED = "select to_char(convert_timezone"
EXISTING = (
    "select count(*) from ami_connect.readings where org_id = 'DEMO' and flowtime >="
)
EXPECTED = (
    "select count(*) from ami_connect.readings where org_id = 'DEMO' "
    "and flowtime >= timestamp_tz_from_parts(2025"
)


class TestDemoAgency(BaseTestCase):

    def test_a_leap_base_year_is_refused(self):
        with self.assertRaisesRegex(ValueError, "leap year"):
            DemoAgency(org_id="DEMO", base_year=2024)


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


class TestConsecutiveRanges(BaseTestCase):

    def test_days_are_grouped_into_runs(self):
        self.assertEqual(
            [
                (date(2026, 12, 3), date(2026, 12, 3)),
                (date(2026, 12, 9), date(2026, 12, 11)),
            ],
            consecutive_ranges(
                [
                    date(2026, 12, 3),
                    date(2026, 12, 9),
                    date(2026, 12, 10),
                    date(2026, 12, 11),
                ]
            ),
        )

    def test_no_days(self):
        self.assertEqual([], consecutive_ranges([]))


class TestHasSourceDay(BaseTestCase):

    def test_february_29_alone_has_none(self):
        self.assertFalse(has_source_day(date(2028, 2, 29), date(2028, 2, 29)))

    def test_any_other_day_has_one(self):
        self.assertTrue(has_source_day(date(2028, 2, 29), date(2028, 3, 1)))
        self.assertTrue(has_source_day(date(2026, 12, 11), date(2026, 12, 11)))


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
                if isinstance(answer, int):
                    self.rowcount = answer
                else:
                    self._next = answer
                break

    def fetchone(self):
        return self._next

    def fetchall(self):
        return self._next or []

    def started_with(self, prefix):
        return [s for s in self.executed if s.startswith(prefix)]


def extender_with(cursor):
    sink = Mock()
    sink.readings_table = "ami_connect.readings"
    sink.detection_table = "wavelet.global_irrigation_detection"
    conn = Mock()
    conn.cursor.return_value = cursor
    sink.sink_config.connection.return_value = conn
    extender = DemoDataExtender(
        AGENCY, sink, "ami_connect.meters", "wavelet.recompute_irrigation"
    )
    return extender, sink


class TestCopyReadings(BaseTestCase):

    def test_copies_the_missing_days_from_the_base_year(self):
        cursor = FakeCursor(
            [
                (LAST_LOADED, ("2026-12-10",)),
                (EXPECTED, (2000,)),
                (EXISTING, (0,)),
                ("insert into", 2000),
            ]
        )
        extender, _ = extender_with(cursor)
        extender.copy_readings(NOW)
        insert = cursor.started_with("insert into")[0]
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
        self.assertIn("from ami_connect.meters", insert)
        self.assertIn("row_active_until is null", insert)
        self.assertIn("commit", cursor.executed)

    def test_nothing_to_do_when_loaded_through_yesterday(self):
        cursor = FakeCursor([(LAST_LOADED, ("2026-12-11",))])
        extender, _ = extender_with(cursor)
        extender.copy_readings(NOW)
        self.assertEqual([], cursor.started_with("insert"))

    def test_the_last_loaded_day_is_looked_for_among_the_days_that_are_over(self):
        cursor = FakeCursor([(LAST_LOADED, ("2026-12-11",))])
        extender, _ = extender_with(cursor)
        extender.copy_readings(NOW)
        self.assertIn(
            "and flowtime < timestamp_tz_from_parts(2026, 12, 12, 0, 0, 0, 0, 'America/Los_Angeles')",
            cursor.started_with(LAST_LOADED)[0],
        )

    def test_existing_readings_in_the_range_stop_the_copy(self):
        cursor = FakeCursor([(LAST_LOADED, ("2026-12-10",)), (EXISTING, (5,))])
        extender, _ = extender_with(cursor)
        with self.assertRaisesRegex(Exception, "already exist"):
            extender.copy_readings(NOW)
        self.assertEqual([], cursor.started_with("insert"))

    def test_a_short_insert_is_rolled_back(self):
        cursor = FakeCursor(
            [
                (LAST_LOADED, ("2026-12-10",)),
                (EXPECTED, (2000,)),
                (EXISTING, (0,)),
                ("insert into", 1999),
            ]
        )
        extender, _ = extender_with(cursor)
        with self.assertRaisesRegex(Exception, "expected 2000"):
            extender.copy_readings(NOW)
        self.assertIn("rollback", cursor.executed)
        self.assertNotIn("commit", cursor.executed)

    def test_a_day_with_nothing_to_copy_is_an_error(self):
        cursor = FakeCursor(
            [(LAST_LOADED, ("2026-12-10",)), (EXPECTED, (0,)), (EXISTING, (0,))]
        )
        extender, _ = extender_with(cursor)
        with self.assertRaisesRegex(Exception, "no readings to copy"):
            extender.copy_readings(NOW)
        self.assertEqual([], cursor.started_with("insert"))

    def test_february_29_copies_nothing_without_an_error(self):
        cursor = FakeCursor(
            [
                (LAST_LOADED, ("2028-02-28",)),
                (EXPECTED, (0,)),
                (EXISTING, (0,)),
                ("insert into", 0),
            ]
        )
        extender, _ = extender_with(cursor)
        # 2028-03-01 09:00 UTC is 01:00 Pacific on March 1: yesterday is February 29
        extender.copy_readings(datetime(2028, 3, 1, 9, 0, tzinfo=pytz.utc))
        self.assertIn("commit", cursor.executed)

    def test_no_recent_readings_is_an_error(self):
        cursor = FakeCursor([(LAST_LOADED, (None,))])
        extender, _ = extender_with(cursor)
        with self.assertRaisesRegex(Exception, "by hand"):
            extender.copy_readings(NOW)

    def test_the_longest_catch_up_is_copied(self):
        last_loaded = date(2026, 12, 11) - timedelta(days=MAX_CATCH_UP_DAYS)
        cursor = FakeCursor(
            [
                (LAST_LOADED, (last_loaded.isoformat(),)),
                (EXPECTED, (2000,)),
                (EXISTING, (0,)),
                ("insert into", 2000),
            ]
        )
        extender, _ = extender_with(cursor)
        extender.copy_readings(NOW)
        self.assertEqual(1, len(cursor.started_with("insert into")))

    def test_a_longer_gap_is_refused_before_anything_is_written(self):
        last_loaded = date(2026, 12, 11) - timedelta(days=MAX_CATCH_UP_DAYS + 1)
        cursor = FakeCursor([(LAST_LOADED, (last_loaded.isoformat(),))])
        extender, _ = extender_with(cursor)
        with self.assertRaisesRegex(Exception, "filled by hand"):
            extender.copy_readings(NOW)
        self.assertEqual([], cursor.started_with("insert"))

    def test_every_copied_day_is_inside_the_post_processors_window(self):
        self.assertLess(MAX_CATCH_UP_DAYS, POST_PROCESS_DAYS)


class TestDetectIrrigation(BaseTestCase):

    COMPLETE = ("irrigation recompute complete for DEMO: 0 rows deleted, 10 inserted",)

    def test_recomputes_the_unclassified_days(self):
        cursor = FakeCursor(
            [
                ("with readings as", [("2026-12-10",), ("2026-12-11",)]),
                ("call", self.COMPLETE),
            ]
        )
        extender, _ = extender_with(cursor)
        extender.detect_irrigation(NOW)
        self.assertEqual(
            [
                "call wavelet.recompute_irrigation('DEMO', '2026-12-10'::date, '2026-12-12'::date, false)"
            ],
            cursor.started_with("call"),
        )

    def test_classified_days_between_unclassified_ones_are_left_alone(self):
        cursor = FakeCursor(
            [
                ("with readings as", [("2026-12-03",), ("2026-12-11",)]),
                ("call", self.COMPLETE),
            ]
        )
        extender, _ = extender_with(cursor)
        extender.detect_irrigation(NOW)
        self.assertEqual(
            [
                "call wavelet.recompute_irrigation('DEMO', '2026-12-03'::date, '2026-12-04'::date, false)",
                "call wavelet.recompute_irrigation('DEMO', '2026-12-11'::date, '2026-12-12'::date, false)",
            ],
            cursor.started_with("call"),
        )

    def test_nothing_to_recompute(self):
        cursor = FakeCursor([("with readings as", [])])
        extender, _ = extender_with(cursor)
        extender.detect_irrigation(NOW)
        self.assertEqual([], cursor.started_with("call"))

    def test_checks_the_post_processors_window(self):
        cursor = FakeCursor([("with readings as", [])])
        extender, _ = extender_with(cursor)
        extender.detect_irrigation(NOW)
        check = cursor.started_with("with readings as")[0]
        self.assertIn(
            "flowtime >= timestamp_tz_from_parts(2026, 11, 12, 0, 0, 0, 0, 'America/Los_Angeles')",
            check,
        )
        self.assertIn(
            "flowtime < timestamp_tz_from_parts(2026, 12, 12, 0, 0, 0, 0, 'America/Los_Angeles')",
            check,
        )

    def test_refuses_to_run_beside_the_detection_task(self):
        extender, _ = extender_with(FakeCursor([]))
        # 14:10 UTC in December is 06:10 Pacific
        with self.assertRaisesRegex(Exception, "06:00 Pacific"):
            extender.detect_irrigation(datetime(2026, 12, 12, 14, 10, tzinfo=pytz.utc))

    def test_a_recompute_that_changed_nothing_fails(self):
        cursor = FakeCursor(
            [
                ("with readings as", [("2026-12-11",)]),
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
            extender.detect_irrigation(NOW)


class TestDetectIrrigationFromTheSink(BaseTestCase):

    def extender(self, unclassified):
        cursor = FakeCursor([("with readings as", unclassified)])
        sink = Mock()
        sink.readings_table = "ami_connect.readings"
        sink.detection_table = "wavelet.global_irrigation_detection"
        sink.sink_config.connection.return_value.cursor.return_value = cursor
        extender = DemoDataExtender(
            DemoAgency(
                org_id="DEMO", base_year=2025, irrigation_district_override=12.0
            ),
            sink,
            "ami_connect.meters",
            "wavelet.recompute_irrigation",
            detects_from_sink=True,
        )
        return extender, sink, cursor

    def test_replaces_the_unclassified_days_from_the_sink(self):
        extender, sink, cursor = self.extender([("2026-12-03",), ("2026-12-11",)])

        extender.detect_irrigation(NOW)

        self.assertEqual(
            [
                call(12.0, day, day, allow_removal=False)
                for day in (date(2026, 12, 3), date(2026, 12, 11))
            ],
            sink.replace_irrigation_hours.call_args_list,
        )
        self.assertEqual([], cursor.started_with("call"))

    def test_runs_at_the_hour_of_the_suspended_task(self):
        extender, sink, _ = self.extender([("2026-12-11",)])

        # 14:10 UTC in December is 06:10 Pacific
        extender.detect_irrigation(datetime(2026, 12, 12, 14, 10, tzinfo=pytz.utc))

        sink.replace_irrigation_hours.assert_called_once()


class TestPostProcess(BaseTestCase):

    def test_the_window_is_the_last_30_days(self):
        extender, sink = extender_with(FakeCursor([]))
        extender.post_process("run", NOW)
        run_id, start, end = sink.exec_postprocessor.call_args.args
        self.assertEqual("run", run_id)
        self.assertEqual(datetime(2026, 12, 12, 9, 0), end)
        self.assertEqual(end - timedelta(days=30), start)
