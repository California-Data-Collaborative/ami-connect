from datetime import date, datetime
from unittest.mock import MagicMock, call, patch

from typer.testing import CliRunner

import cli
from amiadapters.configuration.models import IrrigationDetectionMode
from amiadapters.storage.snowflake import SnowflakeStorageSink
from test.base_test_case import BaseTestCase

READINGS = {
    "rows": 1234567,
    "devices": 850,
    "first_reading": "2025-03-01 00:00 -08:00",
    "last_reading": "2026-12-27 23:00 -08:00",
    "days_with_readings": 662,
    "days_spanned": 667,
    "median_devices_per_day": 838,
    "intervals": [(60, 0.987), (120, 0.008)],
    "offsets": [("-08:00", 700000), ("-07:00", 534567)],
}


def adapter(org_id, override=None):
    result = MagicMock()
    result.org_id = org_id
    result.irrigation_district_override = override
    result.storage_sinks = [MagicMock(spec=SnowflakeStorageSink)]
    return result


class CliIrrigationTestCase(BaseTestCase):

    def setUp(self):
        self.new = adapter("new_district")
        self.live = adapter("live_district", override=16.0)
        self.no_override = adapter("no_detection")
        self.sink = self.new.storage_sinks[0]
        self.configuration = configuration = MagicMock()
        configuration.irrigation_detection_mode.return_value = (
            IrrigationDetectionMode.SNOWFLAKE_TASK
        )
        configuration.adapters.return_value = [self.new, self.live, self.no_override]
        for patcher in (
            patch.object(
                cli.AMIAdapterConfiguration,
                "from_database",
                return_value=configuration,
            ),
            patch("cli.set_global_aws_region"),
            patch("cli.set_global_aws_profile"),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)

    def invoke(self, *args):
        return CliRunner().invoke(cli.app, list(args))


class TestIrrigationProfile(CliIrrigationTestCase):

    def setUp(self):
        super().setUp()
        self.sink.irrigation_reading_profile.return_value = READINGS
        self.sink.interval_value_percentiles.return_value = {
            "new_district": (0.75, 4.5, 21.0, 74.8),
            "live_district": (0.75, 5.2, 24.7, 71.1),
        }

    def profile(self, org_id="new_district"):
        return self.invoke("irrigation-profile", "--org-id", org_id)

    def test_describes_the_readings_beside_the_districts_that_have_an_override(self):
        result = self.profile()

        self.assertEqual(0, result.exit_code, result.output)
        self.sink.interval_value_percentiles.assert_called_once_with(
            ["new_district", "live_district"]
        )
        self.assertIn("rows:          1,234,567", result.output)
        self.assertIn("662 of 667 days", result.output)
        self.assertIn("60 min (98.7%)", result.output)
        self.assertNotIn("no_detection", result.output)

    def test_calls_nothing_that_writes(self):
        self.profile()

        self.assertEqual(
            {"irrigation_reading_profile", "interval_value_percentiles"},
            {name for name, _, _ in self.sink.method_calls},
        )

    def test_refuses_an_unknown_org(self):
        result = self.profile("nobody")

        self.assertEqual(1, result.exit_code)
        self.assertIn("No configured adapter for org_id nobody", result.output)

    def test_refuses_an_org_without_readings(self):
        self.sink.irrigation_reading_profile.return_value = READINGS | {"rows": 0}

        result = self.profile()

        self.assertEqual(1, result.exit_code)
        self.assertIn("No readings", result.output)


class TestBackfillIrrigationDetection(CliIrrigationTestCase):

    WRITES = ("replace_irrigation_hours", "backfill_irrigation_detection")

    def setUp(self):
        super().setUp()
        self.sink.is_detected_by_snowflake_task.return_value = False
        self.sink.first_reading_day.return_value = date(2026, 1, 1)
        self.sink.count_readings.return_value = 1000
        self.sink.replace_irrigation_hours.return_value = "recompute complete"
        self.sink.irrigation_shares.return_value = {
            "new_district": (100_000, 4_200, 50),
            "live_district": (500_000, 18_000, 900),
        }

    def backfill(self, *args, org_id="new_district", override="12"):
        return self.invoke(
            "backfill-irrigation-detection",
            "--org-id",
            org_id,
            "--override",
            override,
            *args,
        )

    def assert_refused(self, result, message):
        self.assertEqual(1, result.exit_code, result.output)
        self.assertIn(message, result.output)
        for name in self.WRITES:
            getattr(self.sink, name).assert_not_called()

    def test_replaces_consecutive_windows_then_builds_events_and_validates(self):
        result = self.backfill("--end-date", "2026-03-05")

        self.assertEqual(0, result.exit_code, result.output)
        self.assertEqual(
            [
                call(12.0, date(2026, 1, 1), date(2026, 1, 30), False),
                call(12.0, date(2026, 1, 31), date(2026, 3, 1), False),
                call(12.0, date(2026, 3, 2), date(2026, 3, 5), False),
            ],
            self.sink.replace_irrigation_hours.call_args_list,
        )
        _, start, end = self.sink.backfill_irrigation_detection.call_args.args
        self.assertEqual((datetime(2026, 1, 1), datetime(2026, 3, 5)), (start, end))
        self.sink.irrigation_shares.assert_called_once_with(
            ["new_district", "live_district"]
        )
        self.assertIn("4.20%", result.output)

    def test_ends_today_by_default_and_passes_allow_removal(self):
        today = datetime.now(cli.PACIFIC).date()
        self.sink.first_reading_day.return_value = today

        result = self.backfill("--allow-removal")

        self.assertEqual(0, result.exit_code, result.output)
        self.sink.replace_irrigation_hours.assert_called_once_with(
            12.0, today, today, True
        )

    def test_refuses_a_bad_override(self):
        for override in ("0", "-1", "nan", "inf"):
            with self.subTest(override=override):
                self.assert_refused(
                    self.backfill(override=override), "must be a finite number above 0"
                )

    def test_refuses_an_org_with_a_configured_override_and_names_the_dag(self):
        self.sink = self.live.storage_sinks[0]

        self.assert_refused(self.backfill(org_id="live_district"), "event-resync DAG")

    def test_refuses_an_unknown_org(self):
        self.assert_refused(self.backfill(org_id="nobody"), "No configured adapter")

    def test_refuses_an_org_without_exactly_one_snowflake_sink(self):
        for sinks in ([], [self.sink, self.sink]):
            with self.subTest(sinks=len(sinks)):
                self.new.storage_sinks = sinks
                self.assert_refused(self.backfill(), "Expected one Snowflake sink")

    def test_refuses_dates_that_make_no_sense(self):
        self.assert_refused(
            self.backfill("--start-date", "2026-02-02", "--end-date", "2026-02-01"),
            "is after the last",
        )
        self.assert_refused(self.backfill("--end-date", "2999-01-01"), "after today")

    def test_refuses_without_readings(self):
        self.sink.count_readings.return_value = 0
        self.assert_refused(self.backfill(), "No readings for new_district from")

        self.sink.first_reading_day.return_value = None
        self.assert_refused(self.backfill(), "No readings for new_district")

    def test_a_failed_window_stops_and_says_what_is_done(self):
        self.sink.replace_irrigation_hours.side_effect = ["ok", Exception("boom")]

        result = self.backfill("--end-date", "2026-03-05")

        self.assertEqual(1, result.exit_code)
        self.assertIn("Failed at 2026-01-31 to 2026-03-01: boom", result.output)
        self.assertIn(
            "Windows done: 2026-01-01 to 2026-01-30 (1 of 3 windows)", result.output
        )
        self.assertIn("run the same command again", result.output)
        self.assertEqual(2, self.sink.replace_irrigation_hours.call_count)
        self.sink.backfill_irrigation_detection.assert_not_called()

    def test_failed_events_say_how_to_build_them(self):
        self.sink.backfill_irrigation_detection.side_effect = Exception("boom")

        result = self.backfill("--end-date", "2026-01-02")

        self.assertEqual(1, result.exit_code)
        self.assertIn(
            "python cli.py backfill-irrigation --org-ids new_district "
            "--start-date 2026-01-01 --end-date 2026-01-02",
            result.output,
        )

    def in_mode(self, mode):
        self.configuration.irrigation_detection_mode.return_value = mode

    def test_refuses_a_district_the_snowflake_task_lists_until_live(self):
        self.sink.is_detected_by_snowflake_task.return_value = True
        for mode in (
            IrrigationDetectionMode.SNOWFLAKE_TASK,
            IrrigationDetectionMode.SHADOW,
        ):
            with self.subTest(mode=mode):
                self.in_mode(mode)
                self.assert_refused(self.backfill(), "already writes its detection")

    def test_refuses_when_the_district_list_cannot_be_read(self):
        self.sink.is_detected_by_snowflake_task.side_effect = Exception("no access")
        for mode in (
            IrrigationDetectionMode.SNOWFLAKE_TASK,
            IrrigationDetectionMode.SHADOW,
        ):
            with self.subTest(mode=mode):
                self.in_mode(mode)
                self.assert_refused(self.backfill(), "Could not read")

    def test_does_not_ask_for_the_district_list_once_live(self):
        self.in_mode(IrrigationDetectionMode.LIVE)
        self.sink.is_detected_by_snowflake_task.side_effect = Exception("dropped")

        result = self.backfill("--end-date", "2026-01-02")

        self.assertEqual(0, result.exit_code, result.output)
        self.sink.is_detected_by_snowflake_task.assert_not_called()
