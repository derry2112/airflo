"""Regression tests for Way4 channel selection without importing Airflow."""
import ast
import json
from contextlib import closing
from datetime import datetime
import logging
from pathlib import Path
import unittest
from types import SimpleNamespace
from unittest.mock import Mock


DAG_PATH = (
    Path(__file__).resolve().parents[1]
    / "dags/payment-and-collection-platform/acquiring/dag_replicate_settlement_doc.py"
)
CHECKPOINT = datetime(2026, 12, 3)


class SettlementChannelSelectionTest(unittest.TestCase):
    def setUp(self):
        tree = ast.parse(DAG_PATH.read_bytes())
        sync_doc = next(
            node for node in ast.walk(tree)
            if isinstance(node, ast.FunctionDef) and node.name == "sync_doc"
        )
        sync_doc.decorator_list = []
        self.scope = {
            "datetime": datetime,
            "logging": logging,
            "_truncate_oracle_temp": Mock(),
            "_fill_oracle_temp": Mock(),
            "_update_staging_doc": Mock(return_value=1),
            "_save_error_log": Mock(),
        }
        module = ast.Module(body=[sync_doc], type_ignores=[])
        exec(compile(module, str(DAG_PATH), "exec"), self.scope)

    def sync(self, staging_channels, way4_rows):
        self.scope["_get_candidate_doc"] = Mock(
            side_effect=[[(10, CHECKPOINT, "target-ref", *staging_channels)], []]
        )
        self.scope["_get_way4_doc"] = Mock(return_value=way4_rows)
        return self.scope["sync_doc"](CHECKPOINT.isoformat())

    def test_existing_source_allows_way4_with_only_target(self):
        result = self.sync(("SRC", None), [(10, None, "TGT", None, "target-ref")])
        self.assertEqual(result["count_data"], 1)
        self.scope["_update_staging_doc"].assert_called_once_with(
            [("SRC", "TGT", None, "target-ref", 10)]
        )

    def test_existing_target_allows_way4_with_only_source(self):
        result = self.sync((None, "TGT"), [(10, "SRC", None, None, "target-ref")])
        self.assertEqual(result["count_data"], 1)
        self.scope["_update_staging_doc"].assert_called_once_with(
            [("SRC", "TGT", None, "target-ref", 10)]
        )

    def test_both_missing_allow_a_single_partial_donor(self):
        for source, target in (("SRC", None), (None, "TGT")):
            with self.subTest(source=source, target=target):
                update = self.scope["_update_staging_doc"]
                update.reset_mock()
                result = self.sync((None, None), [(10, source, target, None, "target-ref")])
                self.assertEqual(result["count_data"], 1)
                update.assert_called_once_with([(source, target, None, "target-ref", 10)])

    def test_both_missing_do_not_combine_conflicting_partial_donors(self):
        with self.assertLogs(level="WARNING") as logs:
            result = self.sync(
                (None, None),
                [(10, "SRC", None, None, "target-ref"), (10, None, "TGT", None, "target-ref")],
            )
        self.scope["_update_staging_doc"].assert_not_called()
        self.assertEqual(result, {"last_amnd_date": CHECKPOINT.isoformat(), "count_data": 0})
        self.scope["_save_error_log"].assert_not_called()
        self.assertTrue(any("WAY4_CHANNEL_CONFLICT" in entry for entry in logs.output))

    def test_conflict_skips_one_candidate_and_returns_checkpoint(self):
        self.scope["_get_candidate_doc"] = Mock(side_effect=[
            [(10, CHECKPOINT, "ref-a", None, None), (10, CHECKPOINT, "ref-b", None, None)],
            [],
        ])
        self.scope["_get_way4_doc"] = Mock(return_value=[
            (10, "A", "B", None, "ref-a"), (10, "C", "D", None, "ref-a"),
            (10, "SRC", "TGT", None, "ref-b"),
        ])
        with self.assertLogs(level="WARNING") as logs:
            result = self.scope["sync_doc"](CHECKPOINT.isoformat())
        self.assertEqual(result, {"last_amnd_date": CHECKPOINT.isoformat(), "count_data": 1})
        self.scope["_update_staging_doc"].assert_called_once_with([
            ("SRC", "TGT", None, "ref-b", 10),
        ])
        self.assertTrue(any("CHECKPOINT_WITH_SKIPS" in entry for entry in logs.output))
        self.scope["_save_error_log"].assert_not_called()

    def test_missing_reference_warns_and_returns_checkpoint(self):
        for missing in (None, "", " "):
            with self.subTest(missing=missing):
                update = self.scope["_update_staging_doc"]
                update.reset_mock()
                candidates = Mock(side_effect=[
                    [(10, CHECKPOINT, missing, None, None)],
                    [(10, CHECKPOINT, "ref-b", None, None)],
                ])
                self.scope["_get_candidate_doc"] = candidates
                self.scope["_get_way4_doc"] = Mock(return_value=[(10, "SRC", "TGT", None, "ref-b")])
                with self.assertLogs(level="WARNING") as logs:
                    result = self.scope["sync_doc"](CHECKPOINT.isoformat())
                self.assertEqual(result, {"last_amnd_date": CHECKPOINT.isoformat(), "count_data": 1})
                self.assertEqual(candidates.call_args.args[:3], (CHECKPOINT, 10, missing))
                update.assert_called_once_with([("SRC", "TGT", None, "ref-b", 10)])
                self.assertTrue(any("MISSING_TARGET_RET_REF_NUMBER" in entry for entry in logs.output))
                self.assertTrue(any("CHECKPOINT_WITH_SKIPS" in entry for entry in logs.output))
                self.scope["_save_error_log"].assert_not_called()

    def test_candidate_query_continues_after_null_reference(self):
        tree = ast.parse(DAG_PATH.read_bytes())
        query = next(
            node for node in ast.walk(tree)
            if isinstance(node, ast.FunctionDef) and node.name == "_get_candidate_doc"
        )
        mssql = Mock()
        scope = {"_mssql": mssql}
        exec(compile(ast.Module(body=[query], type_ignores=[]), str(DAG_PATH), "exec"), scope)
        scope["_get_candidate_doc"](CHECKPOINT, 10, None, 20)
        sql, params = mssql.call_args.args
        self.assertIn("DOC__SUMM__ID = ? AND RET_REF_NUMBER IS NOT NULL", sql)
        self.assertEqual(params, [20, CHECKPOINT, CHECKPOINT, 10, 10])

    def test_way4_with_both_channels_null_still_updates_target(self):
        for staging_channels in ((None, None), ("SRC", None), (None, "TGT")):
            with self.subTest(staging_channels=staging_channels):
                self.scope["_update_staging_doc"].reset_mock()
                result = self.sync(staging_channels, [(10, None, None, "CODE", "target-ref")])
                self.assertEqual(result["count_data"], 1)
                self.scope["_update_staging_doc"].assert_called_once_with(
                    [(None, None, "CODE", "target-ref", 10)]
                )

    def test_donor_with_available_channels_takes_precedence(self):
        self.sync(
            (None, None),
            [(10, None, None, "FALLBACK", "target-ref"),
             (10, "OTHER", None, None, "target-ref"),
             (10, "SRC", "TGT", "CODE", "target-ref")],
        )
        self.scope["_update_staging_doc"].assert_called_once_with(
            [("SRC", "TGT", "CODE", "target-ref", 10)]
        )

    def test_conflicting_existing_channel_blocks_update(self):
        with self.assertLogs(level="WARNING") as logs:
            result = self.sync(("SRC", None), [(10, "OTHER", "TGT", None, "target-ref")])
        self.assertEqual(result, {"last_amnd_date": CHECKPOINT.isoformat(), "count_data": 0})
        self.assertTrue(any("NO_COMPATIBLE_WAY4_DONOR" in entry for entry in logs.output))
        self.scope["_update_staging_doc"].assert_not_called()
        self.scope["_save_error_log"].assert_not_called()

    def test_matching_only_doc_id_or_only_reference_cannot_supply_channels(self):
        with self.assertLogs(level="WARNING") as logs:
            result = self.sync(("SRC", None), [(10, None, "TGT", None, "other-ref"), (20, None, "TGT", None, "target-ref")])
        self.assertEqual(result, {"last_amnd_date": CHECKPOINT.isoformat(), "count_data": 0})
        self.assertTrue(any("NO_COMPATIBLE_WAY4_DONOR" in entry for entry in logs.output))
        self.scope["_update_staging_doc"].assert_not_called()

    def test_missing_donor_does_not_block_other_updates_or_checkpoint(self):
        self.scope["_get_candidate_doc"] = Mock(side_effect=[
            [(10, CHECKPOINT, "no-match", None, None), (10, CHECKPOINT, "match", None, None)], [],
        ])
        self.scope["_get_way4_doc"] = Mock(return_value=[(10, "SRC", "TGT", None, "match")])
        with self.assertLogs(level="WARNING") as logs:
            result = self.scope["sync_doc"](CHECKPOINT.isoformat())
        self.assertEqual(result, {"last_amnd_date": CHECKPOINT.isoformat(), "count_data": 1})
        self.scope["_update_staging_doc"].assert_called_once_with([("SRC", "TGT", None, "match", 10)])
        self.scope["_save_error_log"].assert_not_called()
        self.assertTrue(any("CHECKPOINT_WITH_SKIPS" in entry and "SKIPPED_NO_DONOR=1" in entry for entry in logs.output))

    def test_two_references_for_one_doc_are_updated_in_one_batch(self):
        self.scope["_get_candidate_doc"] = Mock(side_effect=[
            [(10, CHECKPOINT, "ref-a", None, None), (10, CHECKPOINT, "ref-b", None, None)],
            [],
        ])
        self.scope["_get_way4_doc"] = Mock(return_value=[(10, "SRC", "TGT", None, "ref-a"), (10, "TGT", "SRC", None, "ref-b")])
        update = self.scope["_update_staging_doc"]
        update.return_value = 2

        self.assertEqual(self.scope["sync_doc"](CHECKPOINT.isoformat())["count_data"], 2)
        update.assert_called_once_with([
            ("SRC", "TGT", None, "ref-a", 10),
            ("TGT", "SRC", None, "ref-b", 10),
        ])

    def test_staging_skip_still_returns_checkpoint(self):
        self.scope["_update_staging_doc"].return_value = 0
        with self.assertLogs(level="WARNING") as logs:
            result = self.sync((None, None), [(10, "SRC", "TGT", None, "target-ref")])
        self.assertEqual(result, {"last_amnd_date": CHECKPOINT.isoformat(), "count_data": 0})
        self.assertTrue(any("SKIPPED_STAGING_UPDATE=1" in entry for entry in logs.output))
        self.scope["_save_error_log"].assert_not_called()


    def test_save_checkpoint_accepts_zero_updates(self):
        tree = ast.parse(DAG_PATH.read_bytes())
        save = next(
            node for node in ast.walk(tree)
            if isinstance(node, ast.FunctionDef) and node.name == "save_checkpoint"
        )
        save.decorator_list = []
        persist = Mock()
        scope = {"datetime": datetime, "_save_last_amnd_date": persist}
        exec(compile(ast.Module(body=[save], type_ignores=[]), str(DAG_PATH), "exec"), scope)

        scope["save_checkpoint"](None)
        persist.assert_not_called()
        scope["save_checkpoint"]({"last_amnd_date": CHECKPOINT.isoformat(), "count_data": 0})
        persist.assert_called_once_with(CHECKPOINT, 0)


class SettlementUpdateLoggingTest(unittest.TestCase):
    def setUp(self):
        tree = ast.parse(DAG_PATH.read_bytes())
        update = next(
            node for node in ast.walk(tree)
            if isinstance(node, ast.FunctionDef) and node.name == "_update_staging_doc"
        )
        self.connection = Mock()
        self.cursor = self.connection.cursor.return_value
        self.scope = {
            "closing": closing,
            "json": json,
            "logging": logging,
            "config": {"stagging_db": "test"},
            "stagging_conn": SimpleNamespace(
                __setconnection_cursor__=Mock(return_value=self.connection)
            ),
        }
        exec(compile(ast.Module(body=[update], type_ignores=[]), str(DAG_PATH), "exec"), self.scope)

    def test_logs_updated_and_still_empty_counts_per_doc_id(self):
        self.cursor.fetchall.return_value = [(10, 2, 0, 1, 1), (20, 1, 1, 0, 0)]
        updates = [("SRC", "TGT", None, "ref-a", 10), (None, None, None, "ref-b", 10),
                   ("SRC", "TGT", None, "ref-c", 20)]
        with self.assertLogs(level="INFO") as logs:
            self.assertEqual(self.scope["_update_staging_doc"](updates), 3)
        self.connection.commit.assert_called_once()
        inserts = [
            call.args for call in self.cursor.execute.call_args_list
            if "INSERT INTO #TMP_DOC_SYNC" in call.args[0]
        ]
        self.assertEqual(len(inserts), 1)
        self.assertIn("OPENJSON", inserts[0][0])
        self.assertEqual(json.loads(inserts[0][1][0]), [list(row) for row in updates])
        self.assertIn(
            "INFO:root:BATCH_DOC_SYNC DOC__SUMM__ID=10 UPDATED_ROWS=2 "
            "SOURCE_CHANNEL_UPDATED=0 TARGET_CHANNEL_UPDATED=1 BOTH_CHANNELS_STILL_EMPTY=1",
            logs.output,
        )
        self.assertIn(
            "INFO:root:BATCH_DOC_SYNC DOC__SUMM__ID=20 UPDATED_ROWS=1 "
            "SOURCE_CHANNEL_UPDATED=1 TARGET_CHANNEL_UPDATED=0 BOTH_CHANNELS_STILL_EMPTY=0",
            logs.output,
        )

    def test_update_skips_conflicting_target_and_commits_other_rows(self):
        self.cursor.fetchall.side_effect = [[(10, 1, 1, 1, 0)], [(20, "ref-b")]]
        with self.assertLogs(level="WARNING") as logs:
            updated = self.scope["_update_staging_doc"]([
                ("SRC", "TGT", None, "ref-a", 10), ("SRC", "TGT", None, "ref-b", 20),
            ])
        self.assertEqual(updated, 1)
        self.assertIn(
            "WARNING:root:STAGING_UPDATE_SKIPPED DOC__SUMM__ID=20 RET_REF_NUMBER=ref-b",
            logs.output,
        )
        self.connection.commit.assert_called_once()
        self.connection.rollback.assert_not_called()

    def test_conflicting_payload_does_not_reach_sql_server(self):
        with self.assertLogs(level="WARNING") as logs:
            updated = self.scope["_update_staging_doc"]([
                ("A", "TGT", None, "ref-a", 10), ("B", "TGT", None, "ref-a", 10),
            ])
        self.assertEqual(updated, 0)
        self.assertIn(
            "WARNING:root:STAGING_UPDATE_SKIPPED DOC__SUMM__ID=10 RET_REF_NUMBER=ref-a",
            logs.output,
        )
        self.cursor.execute.assert_not_called()
