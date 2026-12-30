import datetime
import logging
import json
import re
from unittest.mock import Mock, patch

import pytz

from amiadapters.adapters.beacon import BEACON_RAW_SNOWFLAKE_LOADER
from amiadapters.metrics.base import NOOP_METRICS
from amiadapters.models import DataclassJSONEncoder, GeneralMeter, GeneralMeterRead
from amiadapters.outputs.base import ExtractOutput
from amiadapters.storage.base import BaseAMIDataQualityCheck
from amiadapters.storage.snowflake import (
    IRRIGATION_STATEMENT_TIMEOUT_SECONDS,
    SnowflakeIrrigationDetectionCoverageCheck,
    SnowflakeStorageSink,
)
from test.base_test_case import BaseTestCase
from test.amiadapters.test_beacon import beacon_meter_and_read_factory


class TestSnowflakeStorageSink(BaseTestCase):

    def setUp(self):
        self.conn = Mock()
        self.mock_cursor = Mock()
        self.conn.cursor.return_value = self.mock_cursor
        self.mock_cursor.fetchone.return_value = (0,)
        sink_config = Mock()
        sink_config.connection.return_value = self.conn
        self.extract_outputs = ExtractOutput(
            {
                "meters_and_reads.json": json.dumps(
                    beacon_meter_and_read_factory(), cls=DataclassJSONEncoder
                )
            }
        )
        self.snowflake_sink = SnowflakeStorageSink(
            "org-id",
            pytz.timezone("Africa/Algiers"),
            sink_config,
            BEACON_RAW_SNOWFLAKE_LOADER,
            NOOP_METRICS,
        )

    def test_upsert_meters(self):
        meters = [
            GeneralMeter(
                org_id="this-utility",
                device_id="1",
                account_id="101",
                location_id=None,
                meter_id="1",
                endpoint_id=None,
                meter_install_date=datetime.datetime(
                    2022, 2, 8, 22, 10, 43, tzinfo=pytz.timezone("Africa/Algiers")
                ),
                meter_size="0.375",
                meter_manufacturer="manufacturer",
                multiplier=None,
                location_address="my street",
                location_city="my town",
                location_state="CA",
                location_zip="12312",
            ),
        ]

        self.snowflake_sink._upsert_meters(
            meters,
            self.conn,
            row_active_from=datetime.datetime.fromisoformat(
                "2025-04-22T21:01:37.605366+00:00"
            ),
        )

        expected_merge_sql = """
            MERGE INTO meters AS target
            USING(
                SELECT CONCAT(tm.org_id, '|', tm.device_id) as merge_key, tm.*
                FROM temp_meters tm
                
                UNION ALL
                
                SELECT NULL as merge_key, tm2.*
                FROM temp_meters tm2
                JOIN meters m2 ON tm2.org_id = m2.org_id AND tm2.device_id = m2.device_id
                WHERE m2.row_active_until IS NULL AND
                    ARRAY_CONSTRUCT(tm2.account_id, tm2.location_id, tm2.meter_id, tm2.endpoint_id, tm2.meter_install_date, tm2.meter_size, tm2.meter_manufacturer, tm2.multiplier, tm2.location_address, tm2.location_city, tm2.location_state, tm2.location_zip)
                    <>
                    ARRAY_CONSTRUCT(m2.account_id, m2.location_id, m2.meter_id, m2.endpoint_id, m2.meter_install_date, m2.meter_size, m2.meter_manufacturer, m2.multiplier, m2.location_address, m2.location_city, m2.location_state, m2.location_zip)
            ) AS source

            ON CONCAT(target.org_id, '|', target.device_id) = source.merge_key
            WHEN MATCHED
                AND target.row_active_until IS NULL
                AND ARRAY_CONSTRUCT(target.account_id, target.location_id, target.meter_id, target.endpoint_id, target.meter_install_date, target.meter_size, target.meter_manufacturer, target.multiplier, target.location_address, target.location_city, target.location_state, target.location_zip)
                    <>
                    ARRAY_CONSTRUCT(source.account_id, source.location_id, source.meter_id, source.endpoint_id, source.meter_install_date, source.meter_size, source.meter_manufacturer, source.multiplier, source.location_address, source.location_city, source.location_state, source.location_zip)
            THEN
                UPDATE SET
                    target.row_active_until = '2025-04-22T21:01:37.605366+00:00'
            WHEN NOT MATCHED THEN
                INSERT (org_id, device_id, account_id, location_id, meter_id, 
                        endpoint_id, meter_install_date, meter_size, meter_manufacturer, 
                        multiplier, location_address, location_city, location_state, location_zip,
                        row_active_from)
                VALUES (source.org_id, source.device_id, source.account_id, source.location_id, source.meter_id, 
                        source.endpoint_id, source.meter_install_date, source.meter_size, source.meter_manufacturer, 
                        source.multiplier, source.location_address, source.location_city, source.location_state, source.location_zip,
                        '2025-04-22T21:01:37.605366+00:00');
        """
        called_query = self.mock_cursor.execute.call_args[0][0]

        # Normalize both queries before comparing
        self.assertEqual(
            self.normalize_sql(called_query), self.normalize_sql(expected_merge_sql)
        )

    def test_upsert_meters__fail_on_duplicate_meter(self):
        meter = GeneralMeter(
            org_id="this-utility",
            device_id="1",
            account_id="101",
            location_id=None,
            meter_id="1",
            endpoint_id=None,
            meter_install_date=datetime.datetime(
                2022, 2, 8, 22, 10, 43, tzinfo=pytz.timezone("Africa/Algiers")
            ),
            meter_size="0.375",
            meter_manufacturer="manufacturer",
            multiplier=None,
            location_address="my street",
            location_city="my town",
            location_state="CA",
            location_zip="12312",
        )

        with self.assertRaises(ValueError):
            self.snowflake_sink._upsert_meters(
                # Same meter twice
                [meter, meter],
                self.conn,
                row_active_from=datetime.datetime.fromisoformat(
                    "2025-04-22T21:01:37.605366+00:00"
                ),
            )

    def test_upsert_reads(self):
        reads = [
            GeneralMeterRead(
                org_id="this-utility",
                device_id="1",
                account_id="101",
                location_id=None,
                flowtime=datetime.datetime(
                    2024, 7, 7, 1, 0, tzinfo=pytz.timezone("Africa/Algiers")
                ),
                register_value=116233.61,
                register_unit="CF",
                interval_value=None,
                interval_unit=None,
                battery=None,
                install_date=None,
                connection=None,
                estimated=None,
            ),
            GeneralMeterRead(
                org_id="this-utility",
                device_id="2",
                account_id=None,
                location_id=None,
                flowtime=datetime.datetime(
                    2024, 7, 7, 1, 0, tzinfo=pytz.timezone("Africa/Algiers")
                ),
                register_value=11,
                register_unit="CF",
                interval_value=None,
                interval_unit=None,
                battery=None,
                install_date=None,
                connection=None,
                estimated=None,
            ),
        ]

        self.snowflake_sink._upsert_reads(reads, self.conn)

        expected_merge_sql = """
            MERGE INTO readings AS target
            USING (
                -- Use GROUP BY to ensure there are no duplicate rows before merge
                SELECT org_id, device_id, flowtime, max(account_id) as account_id, max(location_id) as location_id, 
                    max(register_value) as register_value, max(register_unit) as register_unit,
                    max(interval_value) as interval_value, max(interval_unit) as interval_unit,
                    max(battery) as battery, max(install_date) as install_date, 
                    max(connection) as connection, max(estimated) as estimated
                FROM temp_readings
                GROUP BY org_id, device_id, flowtime
            ) AS source
            ON source.org_id = target.org_id 
                AND source.device_id = target.device_id
                AND source.flowtime = target.flowtime
            WHEN MATCHED THEN
                UPDATE SET
                    target.account_id = source.account_id,
                    target.location_id = source.location_id,
                    target.register_value = source.register_value,
                    target.register_unit = source.register_unit,
                    target.interval_value = source.interval_value,
                    target.interval_unit = source.interval_unit,
                    target.battery = source.battery,
                    target.install_date = source.install_date,
                    target.connection = source.connection,
                    target.estimated = source.estimated
            WHEN NOT MATCHED THEN
                INSERT (org_id, device_id, account_id, location_id, flowtime, 
                        register_value, register_unit, interval_value, interval_unit, battery, install_date, connection, estimated) 
                        VALUES (source.org_id, source.device_id, source.account_id, source.location_id, source.flowtime, 
                    source.register_value, source.register_unit, source.interval_value, source.interval_unit, source.battery, source.install_date, source.connection, source.estimated)
        """
        called_query = self.mock_cursor.execute.call_args[0][0]

        # Normalize both queries before comparing
        self.assertEqual(
            self.normalize_sql(called_query), self.normalize_sql(expected_merge_sql)
        )

    def test_upsert_reads__fail_on_duplicate_meter(self):
        read = GeneralMeterRead(
            org_id="this-utility",
            device_id="1",
            account_id="101",
            location_id=None,
            flowtime=datetime.datetime(
                2024, 7, 7, 1, 0, tzinfo=pytz.timezone("Africa/Algiers")
            ),
            register_value=116233.61,
            register_unit="CF",
            interval_value=None,
            interval_unit=None,
            battery=None,
            install_date=None,
            connection=None,
            estimated=None,
        )

        with self.assertRaises(ValueError):
            self.snowflake_sink._upsert_reads(
                # Same read twice
                [read, read],
                self.conn,
            )

    def normalize_sql(self, sql):
        """Normalize SQL by removing extra whitespace"""
        # Replace multiple spaces, tabs, and newlines with a single space
        normalized = re.sub(r"\s+", " ", sql)
        # Trim leading and trailing whitespace
        return normalized.strip()

    def test_exec_postprocessor__creates_irrigation_tables_per_org(self):
        """
        Verifies that exec_postprocessor creates per-org irrigation tables
        following the leaks pattern: CREATE IF NOT EXISTS, DELETE by date window,
        INSERT from wavelet, and CREATE OR REPLACE for the agg table.
        """
        min_date = datetime.datetime(2025, 1, 1, tzinfo=pytz.UTC)
        max_date = datetime.datetime(2025, 1, 31, tzinfo=pytz.UTC)

        self.snowflake_sink.exec_postprocessor("run-id", min_date, max_date)

        all_sqls = [call[0][0] for call in self.mock_cursor.execute.call_args_list]
        normalized = [self.normalize_sql(sql) for sql in all_sqls]

        # Expects exactly 26 execute calls:
        # 1 meters_score CREATE, 1 meters_score DELETE, 1 meters_score INSERT,
        # 1 meters_score_agg,
        # 1 leaks CREATE, 1 leaks ongoing, 1 leaks stored-start read, 1 leaks recomputed,
        # 1 begin, 2 leaks DELETE,
        # 1 leaks INSERT, 1 commit, 1 leaks_agg,
        # 1 irrigation CREATE, 1 irrigation ongoing, 1 irrigation stored-start read,
        # 1 irrigation detection-row count, 1 irrigation recomputed, 1 irrigation kept-row count,
        # 1 begin, 2 irrigation DELETE, 1 irrigation INSERT, 1 commit, 1 irrigation_agg
        self.assertEqual(26, self.mock_cursor.execute.call_count)

        # --- meters_score detail table ---
        meters_score_create = next(
            (
                s
                for s in normalized
                if "create table if not exists meters_score_org-id" in s.lower()
            ),
            None,
        )
        self.assertIsNotNone(
            meters_score_create, "Should create meters_score_{org_id} table"
        )
        self.assertIn("class_full_name", meters_score_create)
        self.assertIn("score", meters_score_create)
        self.assertIn("stuck_hours", meters_score_create)

        # --- DELETE by org_id ---
        meters_score_delete = next(
            (s for s in normalized if "delete from meters_score_org-id" in s.lower()),
            None,
        )
        self.assertIsNotNone(
            meters_score_delete, "Should DELETE from meters_score_{org_id}"
        )
        self.assertIn("org_id = 'org-id'", meters_score_delete)

        # --- INSERT from readings ---
        meters_score_insert = next(
            (s for s in normalized if "insert into meters_score_org-id" in s.lower()),
            None,
        )
        self.assertIsNotNone(
            meters_score_insert, "Should INSERT into meters_score_{org_id}"
        )
        self.assertIn("ami_connect.readings", meters_score_insert)
        self.assertIn("z_scores", meters_score_insert)
        self.assertIn("2025-01-01", meters_score_insert)
        self.assertIn("2025-01-31", meters_score_insert)

        # --- agg table ---
        meters_score_agg = next(
            (
                s
                for s in normalized
                if "create or replace table meters_score_org-id_agg" in s.lower()
            ),
            None,
        )
        self.assertIsNotNone(
            meters_score_agg, "Should create meters_score_{org_id}_agg table"
        )
        self.assertIn("array_agg", meters_score_agg)
        self.assertIn("avg_score", meters_score_agg)
        self.assertIn("class_full_name", meters_score_agg)

        # --- irrigation detail table ---
        irrigation_create = next(
            (
                s
                for s in normalized
                if "create table if not exists irrigation_org-id" in s.lower()
            ),
            None,
        )
        self.assertIsNotNone(
            irrigation_create, "Should create irrigation_{org_id} table"
        )
        self.assertIn("flowtime_ts", irrigation_create)
        self.assertIn("irrigation_reading_cf", irrigation_create)
        self.assertIn("is_irrigation", irrigation_create)
        self.assertIn("event_seq", irrigation_create)

        # --- DELETE by date window ---
        irrigation_delete = next(
            (s for s in normalized if "delete from irrigation_org-id" in s.lower()),
            None,
        )
        self.assertIsNotNone(
            irrigation_delete, "Should DELETE from irrigation_{org_id}"
        )
        self.assertIn("2025-01-01", irrigation_delete)
        self.assertIn("2025-01-31", irrigation_delete)

        # --- INSERT filtered by org_id and date window ---
        irrigation_insert = next(
            (s for s in normalized if "insert into irrigation_org-id" in s.lower()),
            None,
        )
        self.assertIsNotNone(
            irrigation_insert, "Should INSERT into irrigation_{org_id}"
        )
        self.assertIn("select * from irrigation_org-id_recomputed", irrigation_insert)

        # --- events recomputed from the detection table into a scratch table ---
        irrigation_insert = next(
            (
                s
                for s in normalized
                if "create or replace temporary table irrigation_org-id_recomputed"
                in s.lower()
            ),
            None,
        )
        self.assertIsNotNone(
            irrigation_insert, "Should recompute irrigation_{org_id} events"
        )
        self.assertIn("wavelet.global_irrigation_detection", irrigation_insert)
        self.assertIn("source = 'org-id'", irrigation_insert)
        self.assertIn("2025-01-01", irrigation_insert)
        self.assertIn("2025-01-31", irrigation_insert)
        self.assertIn("conditional_change_event", irrigation_insert)
        # source column renamed to org_id
        self.assertIn("source as org_id", irrigation_insert.lower())
        # Each hour's time is the detection table's flowtime (the real moment, time zone
        # included), not the clock column labeled with the session time zone
        self.assertIn("d.flowtime as flowtime_ts", irrigation_insert.lower())
        self.assertIn("where d.flowtime is not null", irrigation_insert.lower())
        self.assertNotIn("timestamp::timestamp_tz", irrigation_insert.lower())
        self.assertNotIn("ami_connect.readings", irrigation_insert.lower())

        # --- agg table ---
        irrigation_agg = next(
            (
                s
                for s in normalized
                if "create or replace table irrigation_org-id_agg" in s.lower()
            ),
            None,
        )
        self.assertIsNotNone(
            irrigation_agg, "Should create irrigation_{org_id}_agg table"
        )
        self.assertIn("irrigation_reading_sum_cf", irrigation_agg)
        self.assertIn("total_reading_sum_cf", irrigation_agg)
        self.assertNotIn("irrigation_detection_agg", irrigation_agg)

    def test_exec_postprocessor__irrigation_tables_not_shared(self):
        """
        Verifies that the old shared irrigation_detection_agg table is not created.
        """
        min_date = datetime.datetime(2025, 1, 1, tzinfo=pytz.UTC)
        max_date = datetime.datetime(2025, 1, 31, tzinfo=pytz.UTC)

        self.snowflake_sink.exec_postprocessor("run-id", min_date, max_date)

        all_sqls = " ".join(
            call[0][0] for call in self.mock_cursor.execute.call_args_list
        )
        self.assertNotIn(
            "irrigation_detection_agg",
            all_sqls,
            "Should not create the old shared irrigation_detection_agg table",
        )

    def test_exec_leak_detection__recomputes_active_leaks_from_their_start(self):
        """
        Verifies that meters leaking the day before the window are read back from the stored
        start of their leak, however long ago, that the window gets one extra day of readings,
        and that stored rows are replaced from the start of a leak that is still active when
        the window starts.
        """
        min_date = datetime.datetime(2025, 1, 1, tzinfo=pytz.UTC)
        max_date = datetime.datetime(2025, 1, 31, tzinfo=pytz.UTC)
        # The day before the earliest active leak's start, well over a year before the window
        self.mock_cursor.fetchone.return_value = ("2023-06-14",)

        self.snowflake_sink.exec_leak_detection("run-id", min_date, max_date)

        all_sqls = [call[0][0] for call in self.mock_cursor.execute.call_args_list]
        normalized = [self.normalize_sql(sql) for sql in all_sqls]
        # create, ongoing, stored start, recomputed, begin, 2 deletes, insert, commit, agg
        self.assertEqual(10, len(normalized))

        # --- meters leaking the day before the window, with their stored leak start ---
        ongoing = normalized[1]
        self.assertIn("create or replace temporary table leaks_org-id_ongoing", ongoing)
        self.assertIn("min(event_start_ts) as event_start_ts", ongoing)
        self.assertIn("from leaks_org-id", ongoing)
        self.assertIn("dateadd(day, -1, '2025-01-01'::date)", ongoing)
        self.assertIn("group by org_id, device_id", ongoing)
        self.assertIn("dateadd(day, -1, min(event_start_ts)::date)", normalized[2])
        self.assertIn("from leaks_org-id_ongoing", normalized[2])

        # --- recomputed leaks ---
        recomputed = normalized[3]
        self.assertIn(
            "create or replace temporary table leaks_org-id_recomputed", recomputed
        )
        self.assertIn("ami_connect.readings", recomputed)
        self.assertIn("left join leaks_org-id_ongoing o", recomputed)
        # Read back as far as the earliest active leak needs, with no cap
        self.assertIn("r.flowtime::date >= '2023-06-14'", recomputed)
        self.assertIn("r.flowtime::date <= '2025-01-31'", recomputed)
        # Each active leak from the day before its own start, everyone else one day before the window
        self.assertIn(
            "r.flowtime::date >= dateadd(day, -1, '2025-01-01'::date) "
            "or r.flowtime::date >= dateadd(day, -1, o.event_start_ts::date)",
            recomputed,
        )
        self.assertIn("leaks_keep_from", recomputed)
        self.assertIn(
            "where iff(k.keep_from is not null, l.flowtime >= k.keep_from, l.flowtime::date >= '2025-01-01')",
            recomputed,
        )

        # --- the rewrite runs inside one transaction ---
        self.assertEqual("begin", normalized[4])
        self.assertEqual("commit", normalized[8])

        # --- deletes: the window, then earlier rows of leaks recomputed from their start ---
        window_delete = normalized[5]
        self.assertIn("delete from leaks_org-id", window_delete)
        self.assertIn("flowtime_ts::date >= '2025-01-01'", window_delete)
        self.assertIn("flowtime_ts::date <= '2025-01-31'", window_delete)
        earlier_delete = normalized[6]
        self.assertIn("delete from leaks_org-id t using", earlier_delete)
        self.assertIn("from leaks_org-id_recomputed", earlier_delete)
        self.assertIn("t.flowtime_ts >= k.keep_from", earlier_delete)
        self.assertIn("t.flowtime_ts::date < '2025-01-01'", earlier_delete)

        # --- insert and agg ---
        self.assertIn(
            "insert into leaks_org-id select * from leaks_org-id_recomputed",
            normalized[7],
        )
        self.assertIn("create or replace table leaks_org-id_agg", normalized[9])

    def test_exec_leak_detection__reads_one_day_before_the_window_without_active_leaks(
        self,
    ):
        min_date = datetime.datetime(2025, 1, 1, tzinfo=pytz.UTC)
        max_date = datetime.datetime(2025, 1, 31, tzinfo=pytz.UTC)
        self.mock_cursor.fetchone.return_value = (None,)

        self.snowflake_sink.exec_leak_detection("run-id", min_date, max_date)

        recomputed = self.normalize_sql(
            self.mock_cursor.execute.call_args_list[3][0][0]
        )
        self.assertIn("r.flowtime::date >= '2024-12-31'", recomputed)

    def test_exec_leak_detection__rolls_back_when_the_rewrite_fails(self):
        min_date = datetime.datetime(2025, 1, 1, tzinfo=pytz.UTC)
        max_date = datetime.datetime(2025, 1, 31, tzinfo=pytz.UTC)

        def fail_on_insert(sql, *args, **kwargs):
            if "insert into leaks_org-id" in self.normalize_sql(sql):
                raise RuntimeError("warehouse timeout")

        self.mock_cursor.execute.side_effect = fail_on_insert

        with self.assertRaises(RuntimeError):
            self.snowflake_sink.exec_leak_detection("run-id", min_date, max_date)

        normalized = [
            self.normalize_sql(call[0][0])
            for call in self.mock_cursor.execute.call_args_list
        ]
        # begin, the two deletes, the failed insert, then rollback; no commit, no agg rebuild
        self.assertEqual("begin", normalized[4])
        self.assertEqual("rollback", normalized[-1])
        self.assertNotIn("commit", normalized)
        self.assertFalse(any("leaks_org-id_agg" in s for s in normalized))

    def test_exec_postprocessor__runs_leak_detection_after_meters_score(self):
        min_date = datetime.datetime(2025, 1, 1, tzinfo=pytz.UTC)
        max_date = datetime.datetime(2025, 1, 31, tzinfo=pytz.UTC)

        self.snowflake_sink.exec_postprocessor("run-id", min_date, max_date)

        normalized = [
            self.normalize_sql(call[0][0])
            for call in self.mock_cursor.execute.call_args_list
        ]
        # Leak statements come right after the 4 meters_score statements
        self.assertIn("create table if not exists leaks_org-id", normalized[4])
        self.assertIn("create or replace table leaks_org-id_agg", normalized[13])

    def test_backfill_leak_detection__runs_consecutive_windows_oldest_first(self):
        self.snowflake_sink.exec_leak_detection = Mock()
        start_date = datetime.datetime(2026, 2, 8)
        end_date = datetime.datetime(2026, 4, 20)

        self.snowflake_sink.backfill_leak_detection("run-id", start_date, end_date)

        windows = [
            (call[0][1].date(), call[0][2].date())
            for call in self.snowflake_sink.exec_leak_detection.call_args_list
        ]
        self.assertEqual(
            [
                (datetime.date(2026, 2, 8), datetime.date(2026, 3, 9)),
                (datetime.date(2026, 3, 10), datetime.date(2026, 4, 8)),
                (datetime.date(2026, 4, 9), datetime.date(2026, 4, 20)),
            ],
            windows,
        )

    def test_backfill_leak_detection__single_day(self):
        self.snowflake_sink.exec_leak_detection = Mock()
        day = datetime.datetime(2026, 2, 8)

        self.snowflake_sink.backfill_leak_detection("run-id", day, day)

        self.assertEqual(1, self.snowflake_sink.exec_leak_detection.call_count)

    def assert_qmark_binds(self):
        """The sink's connection uses paramstyle qmark: binds are ? with a list, never %(name)s with a dict."""
        for call in self.mock_cursor.execute.call_args_list:
            sql = call[0][0]
            self.assertNotIn("%(", sql)
            if len(call[0]) > 1:
                self.assertIsInstance(call[0][1], (list, tuple))
                self.assertEqual(sql.count("?"), len(call[0][1]))

    def test_recompute_irrigation_detection__waits_for_the_daily_task_then_calls_the_procedure(
        self,
    ):
        # The daily task is running (or due) at the first check, clear at the second
        self.mock_cursor.fetchone.side_effect = [(1,), (0,), ("Recomputed 42 rows",)]
        sleeps = []

        message = self.snowflake_sink.recompute_irrigation_detection(
            datetime.date(2026, 3, 1),
            datetime.date(2026, 3, 31),
            allow_removal=False,
            sleep=sleeps.append,
        )

        self.assertEqual("Recomputed 42 rows", message)
        self.assertEqual(1, len(sleeps))
        self.assert_qmark_binds()
        check_sql, check_params = self.mock_cursor.execute.call_args_list[0][0]
        normalized_check = self.normalize_sql(check_sql).lower()
        self.assertIn(
            "from table(cadc_ami.information_schema.task_history(", normalized_check
        )
        self.assertIn("state = 'executing'", normalized_check)
        self.assertIn("state = 'scheduled'", normalized_check)
        self.assertEqual(
            ["IRRIGATION_DETECTION_DAILY", "CADC_AMI", "WAVELET", 2], check_params
        )
        sql, params = self.mock_cursor.execute.call_args_list[-1][0]
        self.assertEqual("call wavelet.recompute_irrigation(?, ?, ?, ?)", sql)
        # The procedure's last day is not recomputed, so it gets the day after the range
        self.assertEqual(
            ["org-id", datetime.date(2026, 3, 1), datetime.date(2026, 4, 1), False],
            params,
        )

    def test_recompute_irrigation_detection__fails_when_nothing_changed(self):
        self.mock_cursor.fetchone.side_effect = [
            (0,),
            (
                "NOTHING CHANGED for org-id: 3 detection rows of the range would be removed",
            ),
        ]

        with self.assertRaisesRegex(Exception, "NOTHING CHANGED"):
            self.snowflake_sink.recompute_irrigation_detection(
                datetime.date(2026, 3, 1), datetime.date(2026, 3, 31), False
            )

    def test_recompute_irrigation_detection__gives_up_while_the_daily_task_keeps_running(
        self,
    ):
        self.mock_cursor.fetchone.return_value = (1,)

        with self.assertRaisesRegex(Exception, "running or due"):
            self.snowflake_sink.recompute_irrigation_detection(
                datetime.date(2026, 3, 1),
                datetime.date(2026, 3, 31),
                False,
                sleep=lambda seconds: None,
            )
        executed = [call[0][0] for call in self.mock_cursor.execute.call_args_list]
        self.assertFalse(any("recompute_irrigation" in sql for sql in executed))

    def test_request_event_resync__one_row_per_environment_and_event_type(self):
        self.snowflake_sink.request_event_resync(
            ["dev", "staging"],
            ["leak", "irrigation"],
            datetime.date(2026, 3, 1),
            datetime.date(2026, 3, 31),
            allow_mass_delete=False,
            reason="adapter fix",
            requested_by="manual__2026-12-08",
        )

        self.assert_qmark_binds()
        calls = self.mock_cursor.execute.call_args_list
        self.assertIn(
            "create table if not exists ami_connect.event_resync_requests",
            self.normalize_sql(calls[0][0][0]),
        )
        rows = [(call[0][1][0], call[0][1][2]) for call in calls[1:]]
        self.assertEqual(
            [
                ("dev", "leak"),
                ("dev", "irrigation"),
                ("staging", "leak"),
                ("staging", "irrigation"),
            ],
            rows,
        )
        self.assertEqual(
            [
                "dev",
                "org-id",
                "leak",
                datetime.date(2026, 3, 1),
                datetime.date(2026, 3, 31),
                False,
                "adapter fix",
                "manual__2026-12-08",
                # A retried run does not add the row again
                "manual__2026-12-08",
                "dev",
                "org-id",
                "leak",
            ],
            calls[1][0][1],
        )
        self.assertIn(
            "where not exists ( select 1 from ami_connect.event_resync_requests where requested_by = ? "
            "and environment = ? and org_id = ? and event_type = ? )",
            self.normalize_sql(calls[1][0][0]),
        )

    def test_event_building_reads_the_production_tables_by_default(self):
        # The behavior test points these at its own tables; production must keep the real ones
        self.assertEqual(
            "wavelet.global_irrigation_detection", self.snowflake_sink.detection_table
        )
        self.assertEqual("ami_connect.readings", self.snowflake_sink.readings_table)

    def test_exec_irrigation_detection__recomputes_running_events_from_their_start(
        self,
    ):
        """
        Verifies that meters irrigating the day before the window have their detection rows
        and readings read further back, and that stored rows are replaced from the start of an
        event that is still running when the window starts.
        """
        min_date = datetime.datetime(2025, 1, 1, tzinfo=pytz.UTC)
        max_date = datetime.datetime(2025, 1, 31, tzinfo=pytz.UTC)
        # The earliest stored start among the meters still irrigating at the boundary, then the
        # detection-row and kept-row counts
        self.mock_cursor.fetchone.side_effect = [("2024-12-30",), (0,), (0,)]

        self.snowflake_sink.exec_irrigation_detection("run-id", min_date, max_date)

        all_sqls = [call[0][0] for call in self.mock_cursor.execute.call_args_list]
        normalized = [self.normalize_sql(sql) for sql in all_sqls]
        # create, ongoing, stored start, detection count, recomputed, kept count, begin,
        # 2 deletes, insert, commit, agg
        self.assertEqual(12, len(normalized))

        # --- meters irrigating the day before the window ---
        ongoing = normalized[1]
        self.assertIn(
            "create or replace temporary table irrigation_org-id_ongoing", ongoing
        )
        self.assertIn("from irrigation_org-id", ongoing)
        self.assertIn("dateadd(day, -1, '2025-01-01'::date)", ongoing)
        # Only the meter's last stored hour of that day decides whether its event is still running
        self.assertIn(
            "qualify row_number() over (partition by org_id, device_id order by flowtime_ts desc) = 1",
            ongoing,
        )
        self.assertIn(") where is_irrigation", ongoing)
        self.assertIn("event_start_ts", ongoing)

        # --- how far back to read: the earliest stored start of those events ---
        self.assertIn(
            "select to_char(min(event_start_ts)::date, 'YYYY-MM-DD') from irrigation_org-id_ongoing",
            normalized[2],
        )

        # --- detection rows in the window, counted before the rewrite ---
        self.assertIn("select count(*) from", normalized[3])
        self.assertIn("wavelet.global_irrigation_detection", normalized[3])

        # --- recomputed events ---
        recomputed = normalized[4]
        self.assertIn(
            "create or replace temporary table irrigation_org-id_recomputed", recomputed
        )
        # The window is read for every meter; the days before it, from the earliest stored start
        # of a still-running event, only for the meters whose event may still be running and
        # from each one's own stored start.
        self.assertIn("timestamp::date >= '2025-01-01'", recomputed)
        self.assertIn("timestamp::date <= '2025-01-31'", recomputed)
        self.assertIn("join irrigation_org-id_ongoing o", recomputed)
        self.assertIn("d.timestamp::date >= o.event_start_ts::date", recomputed)
        self.assertIn("d.timestamp::date >= '2024-12-30'", recomputed)
        self.assertIn("d.timestamp::date < '2025-01-01'", recomputed)
        # Each hour's time is the detection row's own flowtime; the readings are not read
        self.assertIn("d.flowtime as flowtime_ts", recomputed)
        self.assertIn("where d.flowtime is not null", recomputed)
        self.assertNotIn("ami_connect.readings", recomputed)
        self.assertNotIn("left join irrigation_org-id_ongoing", recomputed)
        self.assertIn("irrigation_keep_from", recomputed)
        self.assertIn(
            "where iff(k.keep_from is not null, b.flowtime_ts >= k.keep_from, b.flowtime_ts::date >= '2025-01-01')",
            recomputed,
        )

        # --- rows kept for the window, for the detection-row check ---
        self.assertIn("from irrigation_org-id_recomputed", normalized[5])
        self.assertIn("flowtime_ts::date >= '2025-01-01'", normalized[5])

        # --- the rewrite runs inside one transaction ---
        self.assertEqual("begin", normalized[6])
        self.assertEqual("commit", normalized[10])

        # --- deletes: the window, then earlier rows of events recomputed from their start ---
        window_delete = normalized[7]
        self.assertIn("delete from irrigation_org-id", window_delete)
        self.assertIn("flowtime_ts::date >= '2025-01-01'", window_delete)
        self.assertIn("flowtime_ts::date <= '2025-01-31'", window_delete)
        earlier_delete = normalized[8]
        self.assertIn("delete from irrigation_org-id t using", earlier_delete)
        self.assertIn("from irrigation_org-id_recomputed", earlier_delete)
        self.assertIn("t.flowtime_ts >= k.keep_from", earlier_delete)
        self.assertIn("t.flowtime_ts::date < '2025-01-01'", earlier_delete)

        # --- insert and agg ---
        self.assertIn(
            "insert into irrigation_org-id select * from irrigation_org-id_recomputed",
            normalized[9],
        )
        self.assertIn("create or replace table irrigation_org-id_agg", normalized[11])

    def test_exec_irrigation_detection__lookback_is_capped_and_empty_without_ongoing(
        self,
    ):
        min_date = datetime.datetime(2025, 1, 1, tzinfo=pytz.UTC)
        max_date = datetime.datetime(2025, 1, 31, tzinfo=pytz.UTC)

        # A stored start older than the cap: read back to the cap, 365 days before the window
        self.mock_cursor.fetchone.side_effect = [("2020-06-01",), (0,), (0,)]
        self.snowflake_sink.exec_irrigation_detection("run-id", min_date, max_date)
        recomputed = self.normalize_sql(
            self.mock_cursor.execute.call_args_list[4][0][0]
        )
        self.assertIn("d.timestamp::date >= '2024-01-02'", recomputed)

        # No meter irrigating at the boundary: nothing before the window is read
        self.mock_cursor.execute.reset_mock()
        self.mock_cursor.fetchone.side_effect = [(None,), (0,), (0,)]
        self.snowflake_sink.exec_irrigation_detection("run-id", min_date, max_date)
        recomputed = self.normalize_sql(
            self.mock_cursor.execute.call_args_list[4][0][0]
        )
        self.assertIn(
            "d.timestamp::date >= '2025-01-01' and d.timestamp::date < '2025-01-01'",
            recomputed,
        )

    def test_exec_irrigation_detection__reports_dropped_detection_rows(self):
        # BaseTestCase silences logging; this test is about a log line
        logging.disable(logging.NOTSET)
        self.addCleanup(logging.disable, logging.CRITICAL)
        min_date = datetime.datetime(2025, 1, 1, tzinfo=pytz.UTC)
        max_date = datetime.datetime(2025, 1, 31, tzinfo=pytz.UTC)

        # stored start, detection rows in the window, rows kept for the window
        self.mock_cursor.fetchone.side_effect = [(None,), (100,), (50,)]
        with self.assertLogs("amiadapters.storage.snowflake", level="ERROR") as logs:
            self.snowflake_sink.exec_irrigation_detection("run-id", min_date, max_date)
        self.assertIn("kept 50 of 100 detection rows", logs.output[0])
        # The rewrite still runs
        normalized = [
            self.normalize_sql(c[0][0]) for c in self.mock_cursor.execute.call_args_list
        ]
        self.assertIn("commit", normalized)

        self.mock_cursor.execute.reset_mock()
        self.mock_cursor.fetchone.side_effect = [(None,), (100,), (99,)]
        with self.assertNoLogs("amiadapters.storage.snowflake", level="ERROR"):
            self.snowflake_sink.exec_irrigation_detection("run-id", min_date, max_date)

    def test_exec_irrigation_detection__rolls_back_when_the_rewrite_fails(self):
        min_date = datetime.datetime(2025, 1, 1, tzinfo=pytz.UTC)
        max_date = datetime.datetime(2025, 1, 31, tzinfo=pytz.UTC)

        def fail_on_insert(sql, *args, **kwargs):
            if "insert into irrigation_org-id" in self.normalize_sql(sql):
                raise RuntimeError("warehouse timeout")

        self.mock_cursor.execute.side_effect = fail_on_insert

        with self.assertRaises(RuntimeError):
            self.snowflake_sink.exec_irrigation_detection("run-id", min_date, max_date)

        normalized = [
            self.normalize_sql(call[0][0])
            for call in self.mock_cursor.execute.call_args_list
        ]
        # begin, the two deletes, the failed insert, then rollback; no commit, no agg rebuild
        self.assertEqual("begin", normalized[6])
        self.assertEqual("rollback", normalized[-1])
        self.assertNotIn("commit", normalized)
        self.assertFalse(any("irrigation_org-id_agg" in s for s in normalized))

    def test_exec_postprocessor__runs_irrigation_detection_after_leaks(self):
        min_date = datetime.datetime(2025, 1, 1, tzinfo=pytz.UTC)
        max_date = datetime.datetime(2025, 1, 31, tzinfo=pytz.UTC)

        self.snowflake_sink.exec_postprocessor("run-id", min_date, max_date)

        normalized = [
            self.normalize_sql(call[0][0])
            for call in self.mock_cursor.execute.call_args_list
        ]
        # Irrigation statements come right after the 4 meters_score and 10 leak statements
        self.assertIn("create table if not exists irrigation_org-id", normalized[14])
        self.assertIn("create or replace table irrigation_org-id_agg", normalized[25])

    def test_backfill_irrigation_detection__runs_consecutive_windows_oldest_first(
        self,
    ):
        self.snowflake_sink.exec_irrigation_detection = Mock()
        start_date = datetime.datetime(2025, 1, 1)
        end_date = datetime.datetime(2025, 3, 15)

        self.snowflake_sink.backfill_irrigation_detection(
            "run-id", start_date, end_date
        )

        calls = self.snowflake_sink.exec_irrigation_detection.call_args_list
        windows = [(call[0][1].date(), call[0][2].date()) for call in calls]
        self.assertEqual(
            [
                (datetime.date(2025, 1, 1), datetime.date(2025, 1, 30)),
                (datetime.date(2025, 1, 31), datetime.date(2025, 3, 1)),
                (datetime.date(2025, 3, 2), datetime.date(2025, 3, 15)),
            ],
            windows,
        )
        # The per event table is not rebuilt per window, only once after the last one
        self.assertTrue(all(call[1] == {"rebuild_agg": False} for call in calls))
        agg_rebuilds = [
            s
            for s in (
                self.normalize_sql(c[0][0])
                for c in self.mock_cursor.execute.call_args_list
            )
            if "create or replace table irrigation_org-id_agg" in s
        ]
        self.assertEqual(1, len(agg_rebuilds))

    def test_backfill_irrigation_detection__single_day(self):
        self.snowflake_sink.exec_irrigation_detection = Mock()
        day = datetime.datetime(2025, 1, 1)

        self.snowflake_sink.backfill_irrigation_detection("run-id", day, day)

        self.assertEqual(1, self.snowflake_sink.exec_irrigation_detection.call_count)

    def test_store_raw(self):
        self.snowflake_sink.store_raw(
            "run-id",
            self.extract_outputs,
        )
        self.assertEqual(2, self.mock_cursor.execute.call_count)

    def test_store_raw__skips_when_no_raw_loader(self):
        self.snowflake_sink.raw_loader = None
        self.snowflake_sink.store_raw(
            "run-id",
            self.extract_outputs,
        )
        self.assertEqual(0, self.mock_cursor.execute.call_count)

    def test_verify_no_duplicate_reads_and_return_oldest_flowtime_finds_oldest_flowtime(
        self,
    ):
        reads = [
            GeneralMeterRead(
                org_id="this-utility",
                device_id="1",
                account_id="101",
                location_id=None,
                flowtime=datetime.datetime(
                    2024, 7, 7, 1, 0, tzinfo=pytz.timezone("Africa/Algiers")
                ),
                register_value=116233.61,
                register_unit="CF",
                interval_value=None,
                interval_unit=None,
                battery=None,
                install_date=None,
                connection=None,
                estimated=None,
            ),
            GeneralMeterRead(
                org_id="this-utility",
                device_id="2",
                account_id=None,
                location_id=None,
                flowtime=datetime.datetime(
                    2024, 9, 7, 1, 0, tzinfo=pytz.timezone("Africa/Algiers")
                ),
                register_value=11,
                register_unit="CF",
                interval_value=None,
                interval_unit=None,
                battery=None,
                install_date=None,
                connection=None,
                estimated=None,
            ),
        ]
        oldest_flowtime = (
            self.snowflake_sink._verify_no_duplicate_reads_and_return_oldest_flowtime(
                reads
            )
        )
        self.assertEqual(
            reads[1].flowtime,
            oldest_flowtime,
        )

    def test_calculate_end_of_backfill_range__returns_min_flowtime(self):
        expected_min = datetime.datetime(2024, 11, 29, 19, 0, tzinfo=pytz.UTC)
        self.mock_cursor.fetchone.return_value = (expected_min,)

        result = self.snowflake_sink.calculate_end_of_backfill_range(
            "some_org",
            datetime.datetime(2023, 1, 1),
            datetime.datetime(2026, 4, 23),
        )

        self.assertEqual(expected_min, result)

    def test_calculate_end_of_backfill_range__returns_max_date_when_no_readings(self):
        max_date = datetime.datetime(2026, 4, 23)
        self.mock_cursor.fetchone.return_value = (None,)

        result = self.snowflake_sink.calculate_end_of_backfill_range(
            "some_org",
            datetime.datetime(2023, 1, 1),
            max_date,
        )

        self.assertEqual(max_date, result)


class TestSnowflakeStorageSinkIrrigationDetection(BaseTestCase):

    PROFILES = "insert into wavelet.irrigation_meter_profile"
    DETECTION = "insert into wavelet.global_irrigation_detection ("
    RUN_AT = pytz.timezone("America/Los_Angeles").localize(
        datetime.datetime(2026, 11, 24, 6)
    )

    def setUp(self):
        self.cursor = Mock()
        self.cursor.rowcount = 7
        self.cursor.fetchone.return_value = (0,)
        connection = Mock()
        connection.cursor.return_value = self.cursor
        sink_config = Mock()
        sink_config.connection.return_value = connection
        self.sink = SnowflakeStorageSink(
            "org-id",
            pytz.timezone("Africa/Algiers"),
            sink_config,
            None,
            NOOP_METRICS,
        )

    def statements(self):
        """
        (SQL on one line, binds) of every statement but the session's time limit, checking that
        each ? has its bind.
        """
        result = []
        for call in self.cursor.execute.call_args_list:
            sql = " ".join(call.args[0].split())
            if sql.startswith("alter session"):
                continue
            binds = list(call.args[1]) if len(call.args) > 1 else []
            self.assertEqual(sql.count("?"), len(binds), sql)
            result.append((sql, binds))
        return result

    def starts(self):
        prefixes = {
            self.PROFILES: "profiles",
            self.DETECTION: "rows",
            "select count(*) from ( select g.source": "guard",
            "select count_if": "removals",
            "delete": "delete",
            "select count(*) from ami_connect.readings": "unprofiled",
        }
        return [
            next((name for p, name in prefixes.items() if sql.startswith(p)), sql)
            for sql, _ in self.statements()
        ]

    def classify(self, **kwargs):
        arguments = {"refresh_profiles": True, "run_at": self.RUN_AT} | kwargs
        return self.sink.classify_irrigation_hours(9.0, **arguments)

    def replace(self, allow_removal=False):
        return self.sink.replace_irrigation_hours(
            9.0,
            datetime.date(2026, 10, 31),
            datetime.date(2026, 11, 1),
            allow_removal,
            run_at=self.RUN_AT,
        )

    def fail_on(self, prefix, times=1):
        failures = [Exception(f"failure {n}") for n in range(1, times + 1)]

        def execute(sql, binds=None):
            if " ".join(sql.split()).startswith(prefix) and failures:
                raise failures.pop(0)

        self.cursor.execute.side_effect = execute

    def test_classify__guards_then_renews_profiles_then_adds_rows(self):
        self.assertEqual(7, self.classify())
        self.assertEqual(["guard", "profiles", "rows"], self.starts())

    def test_classify__covers_midnight_pacific_30_days_back_up_to_the_run(self):
        self.classify()

        guard, profiles, rows = self.statements()
        self.assertEqual(["org-id", "2026-10-25"], guard[1])
        window_start = "2026-10-25T00:00:00-07:00"
        run_at = "2026-11-24T06:00:00-08:00"
        self.assertEqual(
            [
                "org-id",
                window_start,
                run_at,
                "org-id",
                "2026-11-24",
                "2026-11-24",
                "2026-11-24",
                "org-id",
                window_start,
                run_at,
                "2026-11-24",
                run_at,
            ],
            profiles[1],
        )
        self.assertEqual(
            [
                "org-id",
                9.0,
                "org-id",
                window_start,
                "org-id",
                window_start,
                run_at,
                "org-id",
            ],
            rows[1],
        )

    def test_classify__takes_the_days_from_the_pacific_date_of_the_run(self):
        self.classify(run_at=datetime.datetime(2026, 11, 24, 3, tzinfo=pytz.UTC))

        self.assertEqual(["org-id", "2026-10-24"], self.statements()[0][1])

    def test_classify__limits_every_statement_to_the_org(self):
        self.classify()

        guard, profiles, rows = [sql for sql, _ in self.statements()]
        self.assertIn("where g.source = ?", guard)
        self.assertIn("where r.org_id = ?", profiles)
        self.assertIn("where p.source = ?", profiles)
        self.assertEqual(2, profiles.count("where r.org_id = ?"))
        self.assertIn("where g.source = ?", rows)
        self.assertIn("where r.org_id = ?", rows)
        self.assertIn(
            "from wavelet.irrigation_meter_profile where source = ?",
            rows,
        )

    def test_classify__writes_nothing_while_rows_have_no_flowtime(self):
        self.cursor.fetchone.return_value = (1,)

        with self.assertRaises(Exception) as ctx:
            self.classify()

        self.assertIn("have no FLOWTIME", str(ctx.exception))
        self.assertEqual(["guard"], self.starts())

    def test_classify__without_refresh_writes_no_profiles(self):
        self.classify(refresh_profiles=False)

        self.assertEqual(["guard", "rows"], self.starts())

    def test_classify__writes_and_reads_only_the_target_table(self):
        self.classify(target_table="wavelet.global_irrigation_detection_shadow")

        guard, _, rows = [sql for sql, _ in self.statements()]
        self.assertIn("from wavelet.global_irrigation_detection_shadow g", guard)
        self.assertIn("insert into wavelet.global_irrigation_detection_shadow", rows)
        self.assertIn("from wavelet.global_irrigation_detection_shadow g", rows)
        for sql, _ in self.statements():
            self.assertNotRegex(sql, r"global_irrigation_detection\b")

    def test_classify__classifies_and_renews_again_when_the_renewal_fails(self):
        self.fail_on(self.PROFILES)

        self.assertEqual(7, self.classify())

        self.assertEqual(["guard", "profiles", "rows", "profiles"], self.starts())

    def test_classify__lets_the_second_renewal_error_out_after_classifying(self):
        self.fail_on(self.PROFILES, times=2)

        with self.assertRaises(Exception) as ctx:
            self.classify()

        self.assertEqual("failure 2", str(ctx.exception))
        self.assertEqual(["guard", "profiles", "rows", "profiles"], self.starts())

    def test_classify__limits_the_time_of_its_statements_and_lifts_the_limit_after(
        self,
    ):
        limit = "alter session set statement_timeout_in_seconds = 2100"
        lift = "alter session unset statement_timeout_in_seconds"
        for name, prefix, failures, steps in (
            ("succeeds", None, 0, ["guard", "profiles", "rows"]),
            (
                "renewal cancelled",
                self.PROFILES,
                1,
                ["guard", "profiles", "rows", "profiles"],
            ),
            (
                "renewal cancelled twice",
                self.PROFILES,
                2,
                ["guard", "profiles", "rows", "profiles"],
            ),
            ("insert cancelled", self.DETECTION, 1, ["guard", "profiles", "rows"]),
            ("guard fails", "select count(*) from ( select", 1, ["guard"]),
        ):
            with self.subTest(name):
                self.cursor.execute.reset_mock(side_effect=True)
                if prefix:
                    self.fail_on(prefix, times=failures)

                try:
                    self.classify()
                except Exception:
                    pass

                executed = [
                    " ".join(c.args[0].split())
                    for c in self.cursor.execute.call_args_list
                ]
                self.assertEqual(limit, executed[0])
                self.assertEqual(lift, executed[-1])
                self.assertEqual(1, executed.count(limit))
                self.assertEqual(1, executed.count(lift))
                self.assertEqual(steps, self.starts())

    def test_classify__needs_an_override(self):
        for override in (None, 0):
            with self.subTest(override=override), self.assertRaises(ValueError):
                self.sink.classify_irrigation_hours(override, refresh_profiles=True)
        self.cursor.execute.assert_not_called()

    def test_replace__renews_profiles_then_replaces_in_one_transaction(self):
        self.cursor.fetchone.side_effect = [(0, 0, 0), (0,)]

        message = self.replace()

        self.assertEqual(
            [
                "profiles",
                "BEGIN",
                "removals",
                "delete",
                "rows",
                "unprofiled",
                "COMMIT",
            ],
            self.starts(),
        )
        self.assertEqual(
            "irrigation recompute complete for org-id: 7 rows deleted, 7 inserted",
            message,
        )

    def test_replace__takes_null_counts_as_nothing_to_remove(self):
        # What Snowflake answers when every detection row of the range has its reading
        self.cursor.fetchone.side_effect = [(None, None, None), (0,)]

        self.replace()

        self.assertEqual("COMMIT", self.starts()[-1])

    def test_replace__covers_whole_pacific_days_the_last_one_included(self):
        self.cursor.fetchone.side_effect = [(0, 0, 0), (0,)]

        self.replace()

        statements = dict(zip(self.starts(), (b for _, b in self.statements())))
        # The range holds the fall-back day, so its two ends have different offsets
        start, end = "2026-10-31T00:00:00-07:00", "2026-11-02T00:00:00-08:00"
        run_at = "2026-11-24T06:00:00-08:00"
        row_binds = ["org-id", start, end, "2026-10-31", "2026-11-02"]
        self.assertEqual(start, statements["profiles"][1])
        self.assertEqual(row_binds + ["org-id", start, end], statements["removals"])
        self.assertEqual(row_binds, statements["delete"])
        self.assertEqual(
            ["org-id", 9.0, "org-id", start, end, run_at, "org-id"],
            statements["rows"],
        )
        self.assertEqual(
            ["org-id", "org-id", start, end, run_at], statements["unprofiled"]
        )

    def test_replace__refuses_to_remove_rows_without_a_reading(self):
        self.cursor.fetchone.side_effect = [(1, 2, 3)]

        with self.assertRaises(Exception) as ctx:
            self.replace()

        self.assertIn("NOTHING CHANGED", str(ctx.exception))
        self.assertIn(
            "6 detection rows of the range would be removed (1 without FLOWTIME, 2 whose reading has "
            "lost its value, 3 whose reading is gone)",
            str(ctx.exception),
        )
        self.assertEqual(["profiles", "BEGIN", "removals", "ROLLBACK"], self.starts())

    def test_replace__removes_them_when_allowed(self):
        self.cursor.fetchone.side_effect = [(1, 2, 3), (0,)]

        self.replace(allow_removal=True)

        self.assertIn("delete", self.starts())
        self.assertEqual("COMMIT", self.starts()[-1])

    def test_replace__changes_nothing_when_a_reading_has_no_profile(self):
        self.cursor.fetchone.side_effect = [(0, 0, 0), (2,)]

        with self.assertRaises(Exception) as ctx:
            self.replace()

        self.assertIn("have no profile", str(ctx.exception))
        self.assertEqual("ROLLBACK", self.starts()[-1])
        self.assertNotIn("COMMIT", self.starts())

    def test_replace__rolls_back_on_any_error(self):
        self.cursor.fetchone.side_effect = [(0, 0, 0)]
        self.fail_on(self.DETECTION)

        with self.assertRaises(Exception):
            self.replace()

        self.assertEqual("ROLLBACK", self.starts()[-1])

    def test_replace__opens_no_transaction_when_the_renewal_fails(self):
        self.fail_on(self.PROFILES)

        with self.assertRaises(Exception):
            self.replace()

        self.assertEqual(["profiles"], self.starts())

    def test_irrigation_reading_profile__reads_only_and_only_this_org(self):
        self.cursor.fetchone.side_effect = [
            (100, 2, "first", "last"),
            (4, 5, 2),
        ]
        self.cursor.fetchall.side_effect = [[(60, 0.9)], [("-08:00", 100)]]

        result = self.sink.irrigation_reading_profile()

        self.assertEqual(100, result["rows"])
        self.assertEqual([(60, 0.9)], result["intervals"])
        for sql, binds in self.statements():
            self.assertTrue(sql.startswith("select"), sql)
            self.assertIn("where org_id = ?", sql)
            self.assertEqual(["org-id"], binds)

    def test_interval_value_percentiles__binds_the_orgs_asked_about(self):
        self.cursor.fetchall.return_value = [("a", 1, 2, 3, 4)]

        self.assertEqual(
            {"a": (1, 2, 3, 4)}, self.sink.interval_value_percentiles(["a", "b"])
        )

        ((sql, binds),) = self.statements()
        self.assertIn("where org_id in (?, ?) and interval_value > 0", sql)
        self.assertEqual(["a", "b"], binds)

    def test_first_reading_day__is_the_pacific_day_or_none(self):
        self.cursor.fetchone.return_value = ("2025-03-01",)
        self.assertEqual(datetime.date(2025, 3, 1), self.sink.first_reading_day())
        self.cursor.fetchone.return_value = (None,)
        self.assertIsNone(self.sink.first_reading_day())

        for sql, binds in self.statements():
            self.assertIn("where org_id = ?", sql)
            self.assertEqual(["org-id"], binds)

    def test_count_readings__covers_whole_pacific_days(self):
        self.sink.count_readings(
            datetime.date(2026, 10, 31), datetime.date(2026, 11, 1)
        )

        ((_, binds),) = self.statements()
        self.assertEqual(
            ["org-id", "2026-10-31T00:00:00-07:00", "2026-11-02T00:00:00-08:00"],
            binds,
        )

    def test_irrigation_shares__reads_only_the_orgs_asked_about(self):
        self.cursor.fetchall.return_value = [("a", 10, 2, 1)]

        self.assertEqual({"a": (10, 2, 1)}, self.sink.irrigation_shares(["a", "b"]))

        ((sql, binds),) = self.statements()
        self.assertIn("where source in (?, ?)", sql)
        self.assertEqual(["a", "b"], binds)

    def test_is_detected_by_snowflake_task__asks_the_district_list_for_this_org(self):
        for count, expected in ((1, True), (0, False)):
            self.cursor.fetchone.return_value = (count,)
            self.assertEqual(expected, self.sink.is_detected_by_snowflake_task())

        for sql, binds in self.statements():
            self.assertEqual(
                "select count(*) from table(wavelet.irrigation_district_overrides()) where org = ?",
                sql,
            )
            self.assertEqual(["org-id"], binds)


class TestSnowflakeIrrigationDetectionCoverageCheck(BaseTestCase):

    TODAY = datetime.date(2026, 12, 28)

    def setUp(self):
        self.connection = Mock()
        self.cursor = Mock()
        self.connection.cursor.return_value = self.cursor
        self.check = SnowflakeIrrigationDetectionCoverageCheck(
            self.connection, today=self.TODAY
        )

    def run_check(self, gaps, orgs=("org-a", "org-b")):
        self.cursor.fetchall.side_effect = [[(org,) for org in orgs], gaps]
        with patch("amiadapters.storage.snowflake.logger") as logger:
            passed = self.check.check()
        return passed, "\n".join(c.args[0] for c in logger.info.call_args_list)

    def test_is_registered_by_name_and_queries_nothing_until_run(self):
        connection = Mock()

        checks = BaseAMIDataQualityCheck.get_all_checks_by_name(connection)

        check = checks["snowflake-irrigation-detection-coverage"]
        self.assertTrue(check.notify_on_failure())
        connection.cursor.assert_not_called()

    def test_reads_the_orgs_with_an_override_then_both_tables_within_bounds(self):
        passed, _ = self.run_check([])

        self.assertTrue(passed)
        orgs_call, gaps_call = self.cursor.execute.call_args_list
        self.assertIn(
            "where config:irrigation_district_override::float is not null",
            orgs_call.args[0],
        )
        sql, binds = " ".join(gaps_call.args[0].split()), gaps_call.args[1]
        self.assertIn("from wavelet.global_irrigation_detection where source in", sql)
        self.assertIn("from readings r", sql)
        # A reading is classified only by the row of its own org, device and instant
        self.assertIn(
            ") d on d.source = r.org_id and d.device_id = r.device_id and d.flowtime = r.flowtime "
            "where r.org_id in",
            sql,
        )
        self.assertEqual(2, sql.count("flowtime >= ?::timestamp_tz"))
        self.assertEqual(sql.count("?"), len(binds))
        start, end = "2026-06-11T00:00:00-07:00", "2026-12-28T00:00:00-08:00"
        self.assertEqual(["org-a", "org-b", start, end] * 2, binds)

    def test_fails_on_a_gap_in_the_last_29_days(self):
        # The oldest of the 29 days
        passed, logs = self.run_check([("org-a", datetime.date(2026, 11, 29), 5)])

        self.assertFalse(passed)
        self.assertIn("org-a 2026-11-29: 5", logs)
        self.assertNotIn("backfill", logs)

    def test_logs_older_gaps_without_failing(self):
        passed, logs = self.run_check([("org-a", datetime.date(2026, 11, 28), 5)])

        self.assertTrue(passed)
        self.assertIn("org-a 2026-11-28: 5", logs)
        self.assertIn("need a backfill", logs)

    def test_caps_the_logged_org_days(self):
        day = datetime.date(2026, 12, 27)
        gaps = [("org-a", day - datetime.timedelta(days=n), 2) for n in range(29)]
        gaps += [("org-b", day, 1)] * 5

        _, logs = self.run_check(gaps)

        self.assertIn("63 readings on 34 org days", logs)
        self.assertIn("and 4 more org days", logs)

    def test_passes_without_an_org_that_has_an_override(self):
        passed, logs = self.run_check([], orgs=())

        self.assertTrue(passed)
        self.assertIn("No org has an irrigation_district_override", logs)
        self.cursor.execute.assert_called_once()
