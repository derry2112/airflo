"""Regression tests for Way4 channel selection without importing Airflow."""
import ast
from datetime import datetime
import logging
from pathlib import Path
import unittest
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
        result = self.sync(("SRC", None), [(10, None, "TGT", None, "way4-ref")])
        self.assertEqual(result["count_data"], 1)
        self.scope["_update_staging_doc"].assert_called_once_with(
            [("SRC", "TGT", None, "target-ref")]
        )

    def test_existing_target_allows_way4_with_only_source(self):
        result = self.sync((None, "TGT"), [(10, "SRC", None, None, "way4-ref")])
        self.assertEqual(result["count_data"], 1)
        self.scope["_update_staging_doc"].assert_called_once_with(
            [("SRC", "TGT", None, "target-ref")]
        )

    def test_both_missing_require_a_source_with_both_channels(self):
        with self.assertRaisesRegex(RuntimeError, "0 compatible Way4 values"):
            self.sync(
                (None, None),
                [(10, "SRC", None, None, "ref-a"), (10, None, "TGT", None, "ref-b")],
            )
        self.scope["_update_staging_doc"].assert_not_called()
        self.scope["_save_error_log"].assert_called_once()

    def test_conflicting_existing_channel_blocks_update(self):
        with self.assertRaisesRegex(RuntimeError, "0 compatible Way4 values"):
            self.sync(("SRC", None), [(10, "OTHER", "TGT", None, "way4-ref")])
        self.scope["_update_staging_doc"].assert_not_called()

    def test_same_reference_cannot_supply_the_missing_channel(self):
        with self.assertRaisesRegex(RuntimeError, "0 compatible Way4 values"):
            self.sync(("SRC", None), [(10, None, "TGT", None, "target-ref")])
        self.scope["_update_staging_doc"].assert_not_called()
