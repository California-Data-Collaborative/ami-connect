from unittest.mock import MagicMock, patch

from typer.testing import CliRunner

import cli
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
        configuration = MagicMock()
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
