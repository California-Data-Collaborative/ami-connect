import dataclasses
from datetime import datetime, timedelta
from unittest.mock import MagicMock, patch

import pytz

from amiadapters.adapters.base import ExtractRangeCalculator
from amiadapters.adapters.beacon import Beacon360Adapter
from amiadapters.configuration.models import BackfillConfiguration
from amiadapters.storage.snowflake import SnowflakeStorageSink
from test.base_test_case import BaseTestCase


class TestBaseAdapter(BaseTestCase):

    def setUp(self):
        self.adapter = Beacon360Adapter(
            api_user="user",
            api_password="pass",
            use_cache=False,
            pipeline_configuration=self.TEST_PIPELINE_CONFIGURATION,
            org_id="test-org",
            org_timezone=pytz.timezone("Europe/Rome"),
            configured_task_output_controller=self.TEST_TASK_OUTPUT_CONTROLLER_CONFIGURATION,
            configured_metrics=self.TEST_METRICS_CONFIGURATION,
            configured_sinks=[],
        )
        self.range_start = datetime(2026, 1, 1, tzinfo=pytz.UTC)
        self.range_end = datetime(2026, 1, 3, tzinfo=pytz.UTC)

    def test_adapter_has_no_extract_limit_until_configuration_sets_it(self):
        self.assertIsNone(self.adapter.max_extract_days)

    def test_adapter_has_no_irrigation_override_until_configuration_sets_it(self):
        self.assertIsNone(self.adapter.irrigation_district_override)

    def test_datetime_from_iso_str__None_results_in_None(self):
        result = self.adapter.datetime_from_iso_str(None, self.adapter.org_timezone)
        self.assertIsNone(result)

    def test_datetime_from_iso_str__parses_naive_dt_and_replaces_with_utc_offset_if_none_provided(
        self,
    ):
        result = self.adapter.datetime_from_iso_str("2024-08-01 00:54", None)
        self.assertEqual("2024-08-01T00:54:00+00:00", result.isoformat())

    def test_datetime_from_iso_str__parses_naive_dt_and_replaces_offset(
        self,
    ):
        result = self.adapter.datetime_from_iso_str(
            "2024-08-01T00:54:00", self.adapter.org_timezone
        )
        self.assertEqual("2024-08-01T00:54:00+02:00", result.isoformat())

    def test_datetime_from_iso_str__preserves_offset_of_aware_dt(
        self,
    ):
        result = self.adapter.datetime_from_iso_str(
            "2024-08-01T00:54:00+02:00", self.adapter.org_timezone
        )
        self.assertEqual("2024-08-01T00:54:00+02:00", result.isoformat())

    def test_map_meter_size(self):
        cases = [
            ('3/8"', "0.375"),
            (None, None),
        ]
        for size, expected in cases:
            result = self.adapter.map_meter_size(size)
            self.assertEqual(result, expected)

    def test_extract_consumption_for_all_meters__throws_exception_when_range_not_valid(
        self,
    ):
        with self.assertRaises(Exception) as context:
            self.adapter._validate_extract_range(None, self.range_end)

        with self.assertRaises(Exception) as context:
            self.adapter._validate_extract_range(self.range_start, None)

        with self.assertRaises(Exception) as context:
            # End after start
            self.adapter._validate_extract_range(self.range_end, self.range_start)

    def test_map_reading__valid_ccf_conversion(self):
        value, unit = self.adapter.map_reading(12.5, "CCF")
        self.assertEqual(value, 1250)
        self.assertEqual(unit, "CF")

    def test_map_reading__valid_cf_conversion(self):
        value, unit = self.adapter.map_reading(1200, "CF")
        self.assertEqual(value, 1200)
        self.assertEqual(unit, "CF")

    def test_map_reading__valid_gal_conversion(self):
        value, unit = self.adapter.map_reading(2000, "Gallon")
        self.assertAlmostEqual(value, 267.36, delta=0.01)
        self.assertEqual(unit, "CF")

    def test_map_reading__valid_kgal_conversion(self):
        value, unit = self.adapter.map_reading(5, "KGAL")
        self.assertAlmostEqual(value, 668.405, delta=0.01)
        self.assertEqual(unit, "CF")

    def test_map_reading__none_reading(self):
        value, unit = self.adapter.map_reading(None, "CCF")
        self.assertIsNone(value)
        self.assertIsNone(unit)

    def test_map_reading__none_unit(self):
        value, unit = self.adapter.map_reading(10.0, None)
        self.assertEqual(value, 10.0)
        self.assertIsNone(unit)

    def test_map_reading__none_both(self):
        value, unit = self.adapter.map_reading(None, None)
        self.assertIsNone(value)
        self.assertIsNone(unit)

    def test_map_reading__unrecognized_unit(self):
        with self.assertRaises(ValueError, msg="Unrecognized unit of measure: Pounds"):
            self.adapter.map_reading(5.0, "Pounds")


class TestExtractRangeCalculator(BaseTestCase):

    def setUp(self):
        self.snowflake_sink = MagicMock(spec=SnowflakeStorageSink)
        self.snowflake_sink.calculate_end_of_backfill_range.return_value = 3
        sinks = [self.snowflake_sink]
        self.calculator = ExtractRangeCalculator(
            org_id="my_org",
            storage_sinks=sinks,
        )
        self.interval = timedelta(days=2)
        self.lag = timedelta(days=0)

    @patch("amiadapters.adapters.base.datetime")
    def test_calculate_extract_range__both_dates_none(self, mock_datetime):
        # Set up mock for datetime.now()
        now = datetime(2025, 4, 22, 12, 0, 0)
        mock_datetime.now.return_value = now

        # Expected values
        expected_end = now
        expected_start = now - timedelta(days=2)

        # Test when both start and end are None
        result_start, result_end = self.calculator.calculate_extract_range(
            None, None, self.interval, self.lag, backfill_params=None
        )

        # Verify results
        self.assertEqual(result_start, expected_start)
        self.assertEqual(result_end, expected_end)
        mock_datetime.now.assert_called_once()

    @patch("amiadapters.adapters.base.datetime")
    def test_calculate_extract_range__honors_interval_param(self, mock_datetime):
        other_interval = timedelta(days=5)
        calculator = ExtractRangeCalculator(
            org_id="my_org",
            storage_sinks=[],
        )

        end = datetime(2024, 1, 1)
        result_start, result_end = calculator.calculate_extract_range(
            None, end, other_interval, self.lag, backfill_params=None
        )

        # Expected values
        expected_end = end
        expected_start = end - timedelta(days=5)

        # Verify results
        self.assertEqual(result_start, expected_start)
        self.assertEqual(result_end, expected_end)

    def test_calculate_extract_range__start_none_end_provided(self):
        # Provide end date
        end_date = datetime(2025, 4, 22, 12, 0, 0)

        # Expected values
        expected_end = end_date
        expected_start = end_date - timedelta(days=2)

        # Test when start is None and end is provided
        result_start, result_end = self.calculator.calculate_extract_range(
            None, end_date, self.interval, self.lag, backfill_params=None
        )

        # Verify results
        self.assertEqual(result_start, expected_start)
        self.assertEqual(result_end, expected_end)

    def test_calculate_extract_range__start_provided_end_none(self):
        # Provide start date
        start_date = datetime(2025, 4, 20, 12, 0, 0)

        # Expected values
        expected_start = start_date
        expected_end = start_date + timedelta(days=2)

        # Test when start is provided and end is None
        result_start, result_end = self.calculator.calculate_extract_range(
            start_date, None, self.interval, self.lag, backfill_params=None
        )

        # Verify results
        self.assertEqual(result_start, expected_start)
        self.assertEqual(result_end, expected_end)

    def test_calculate_extract_range__both_dates_provided(self):
        # Provide both dates
        start_date = datetime(2025, 4, 20, 12, 0, 0)
        end_date = datetime(2025, 4, 25, 12, 0, 0)

        # Expected values are the same as input
        expected_start = start_date
        expected_end = end_date

        # Test when both start and end are provided
        result_start, result_end = self.calculator.calculate_extract_range(
            start_date, end_date, self.interval, self.lag, backfill_params=None
        )

        # Verify results
        self.assertEqual(result_start, expected_start)
        self.assertEqual(result_end, expected_end)

    def test_calculate_extract_range__backfill_with_no_snowflake_sink(self):
        start_date = datetime(2025, 4, 20, 12, 0, 0)
        end_date = datetime(2025, 4, 25, 12, 0, 0)
        backfill_params = BackfillConfiguration(
            org_id=self.calculator.org_id,
            start_date=start_date,
            end_date=end_date,
            interval_days=3,
            schedule="",
        )

        self.calculator.storage_sinks = [MagicMock()]

        with self.assertRaises(Exception):
            self.calculator.calculate_extract_range(
                None, None, backfill_params=backfill_params
            )

    def test_calculate_extract_range__backfill_with_snowflake_sink(self):
        start_date = datetime(2025, 4, 20, 12, 0, 0)
        end_date = datetime(2025, 4, 25, 12, 0, 0)
        self.snowflake_sink.calculate_end_of_backfill_range.return_value = end_date
        backfill_params = BackfillConfiguration(
            org_id=self.calculator.org_id,
            start_date=start_date,
            end_date=end_date,
            interval_days=3,
            schedule="",
        )

        # Test when backfill
        result_start, result_end = self.calculator.calculate_extract_range(
            None, None, self.interval, self.lag, backfill_params=backfill_params
        )

        expected_start = end_date - timedelta(days=3)
        expected_end = end_date

        # Verify results
        self.assertEqual(result_start, expected_start)
        self.assertEqual(result_end, expected_end)

    def test_calculate_extract_range__backfill_with_snowflake_sink_that_gives_no_oldest_time(
        self,
    ):
        start_date = datetime(2025, 4, 20, 12, 0, 0)
        end_date = datetime(2025, 4, 25, 12, 0, 0)
        self.snowflake_sink.calculate_end_of_backfill_range.return_value = None
        backfill_params = BackfillConfiguration(
            org_id=self.calculator.org_id,
            start_date=start_date,
            end_date=end_date,
            interval_days=3,
            schedule="",
        )

        with self.assertRaises(Exception):
            self.calculator.calculate_extract_range(
                None, None, backfill_params=backfill_params
            )


class TestLoadTransformed(BaseTestCase):

    def setUp(self):
        self.adapter = Beacon360Adapter(
            api_user="user",
            api_password="pass",
            use_cache=False,
            pipeline_configuration=self.TEST_PIPELINE_CONFIGURATION,
            org_id="test-org",
            org_timezone=pytz.timezone("Europe/Rome"),
            configured_task_output_controller=self.TEST_TASK_OUTPUT_CONTROLLER_CONFIGURATION,
            configured_metrics=self.TEST_METRICS_CONFIGURATION,
            configured_sinks=[],
        )
        self.adapter.output_controller = MagicMock()
        self.sink = MagicMock()
        self.adapter.storage_sinks = [self.sink]

    def test_load_transformed__happy_path_calls_sink(self):
        self.adapter.output_controller.read_transformed_meters.return_value = [
            MagicMock()
        ]
        self.adapter.output_controller.read_transformed_meter_reads.return_value = [
            MagicMock()
        ]

        self.adapter.load_transformed("run-1")

        self.sink.store_transformed.assert_called_once()

    def test_load_transformed__raises_when_meters_empty(self):
        self.adapter.output_controller.read_transformed_meters.return_value = []
        self.adapter.output_controller.read_transformed_meter_reads.return_value = [
            MagicMock()
        ]

        with self.assertRaises(Exception) as cm:
            self.adapter.load_transformed("run-1")

        self.assertIn("remove-backfill", str(cm.exception))
        self.sink.store_transformed.assert_not_called()

    def test_load_transformed__raises_when_reads_empty(self):
        self.adapter.output_controller.read_transformed_meters.return_value = [
            MagicMock()
        ]
        self.adapter.output_controller.read_transformed_meter_reads.return_value = []

        with self.assertRaises(Exception) as cm:
            self.adapter.load_transformed("run-1")

        self.assertIn("remove-backfill", str(cm.exception))
        self.sink.store_transformed.assert_not_called()

    def test_load_transformed__raises_when_both_empty(self):
        self.adapter.output_controller.read_transformed_meters.return_value = []
        self.adapter.output_controller.read_transformed_meter_reads.return_value = []

        with self.assertRaises(Exception) as cm:
            self.adapter.load_transformed("run-1")

        self.assertIn("remove-backfill", str(cm.exception))
        self.sink.store_transformed.assert_not_called()


class TestPostProcess(BaseTestCase):

    def setUp(self):
        self.adapter = Beacon360Adapter(
            api_user="user",
            api_password="pass",
            use_cache=False,
            pipeline_configuration=self.TEST_PIPELINE_CONFIGURATION,
            org_id="test-org",
            org_timezone=pytz.timezone("Europe/Rome"),
            configured_task_output_controller=self.TEST_TASK_OUTPUT_CONTROLLER_CONFIGURATION,
            configured_metrics=self.TEST_METRICS_CONFIGURATION,
            configured_sinks=[],
        )
        self.sink = MagicMock()
        self.adapter.storage_sinks = [self.sink]
        self.range_start = datetime(2026, 1, 1, tzinfo=pytz.UTC)
        self.range_end = datetime(2026, 1, 3, tzinfo=pytz.UTC)

    def test_post_process__runs_sink_post_processor_over_the_last_30_days(self):
        before = datetime.today()
        self.adapter.post_process("run-1", self.range_start, self.range_end)
        after = datetime.today()

        self.sink.exec_postprocessor.assert_called_once()
        run_id, start, end = self.sink.exec_postprocessor.call_args.args
        self.assertEqual("run-1", run_id)
        self.assertEqual(timedelta(days=30), end - start)
        self.assertTrue(before <= end <= after)


class TestDetectIrrigation(BaseTestCase):

    def adapter(self, mode, should_run_post_processor=True):
        adapter = Beacon360Adapter(
            api_user="user",
            api_password="pass",
            use_cache=False,
            pipeline_configuration=dataclasses.replace(
                self.TEST_PIPELINE_CONFIGURATION,
                irrigation_detection_mode=mode,
                should_run_post_processor=should_run_post_processor,
            ),
            org_id="test-org",
            org_timezone=pytz.timezone("Europe/Rome"),
            configured_task_output_controller=self.TEST_TASK_OUTPUT_CONTROLLER_CONFIGURATION,
            configured_metrics=self.TEST_METRICS_CONFIGURATION,
            configured_sinks=[],
        )
        adapter.irrigation_district_override = 12.0
        self.sink = MagicMock(spec=SnowflakeStorageSink)
        adapter.storage_sinks = [MagicMock(), self.sink]
        return adapter

    def test_live_writes_the_detection_table_and_renews_profiles(self):
        self.adapter("live").detect_irrigation("run-1")

        self.sink.classify_irrigation_hours.assert_called_once_with(
            12.0, refresh_profiles=True, target_table=None
        )

    def test_shadow_writes_the_shadow_table_and_leaves_profiles(self):
        self.adapter("shadow").detect_irrigation("run-1")

        self.sink.classify_irrigation_hours.assert_called_once_with(
            12.0,
            refresh_profiles=False,
            target_table="wavelet.global_irrigation_detection_shadow",
        )

    def test_nothing_is_written_while_the_snowflake_task_runs_detection(self):
        self.adapter("snowflake_task").detect_irrigation("run-1")

        self.sink.classify_irrigation_hours.assert_not_called()

    def test_skipped_when_post_processors_are_off(self):
        self.adapter("live", should_run_post_processor=False).detect_irrigation("r")

        self.sink.classify_irrigation_hours.assert_not_called()
