import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest

from sqlite_utils import execute_queries, split_prediction_statements


class SQLitePredictionStatementsTests(unittest.TestCase):
    def test_existing_statement_lists_are_unchanged(self):
        statements = [" SELECT ';'; -- trailing comment;", "SELECT 2"]
        self.assertEqual(split_prediction_statements(statements), statements)
        self.assertEqual(split_prediction_statements([]), [])

    def test_split_preserves_order_and_semicolons_in_strings(self):
        script = "SELECT 'a;''b'; SELECT 2"
        self.assertEqual(split_prediction_statements([script]), ["SELECT 'a;''b';", "SELECT 2"])

    def test_preserves_comment_with_following_statement(self):
        script = "SELECT 1; /* ignore ; */ SELECT 2; -- final ;"
        self.assertEqual(split_prediction_statements([script]), ["SELECT 1;", "/* ignore ; */ SELECT 2;"])

    def test_trigger_body_stays_together(self):
        trigger = (
            "CREATE TRIGGER log_insert AFTER INSERT ON items BEGIN "
            "INSERT INTO audit VALUES (NEW.id); "
            "INSERT INTO audit VALUES (NEW.id + 1); END;"
        )
        script = trigger + " INSERT INTO items VALUES (5); SELECT id FROM audit ORDER BY id"
        expected = [trigger, "INSERT INTO items VALUES (5);", "SELECT id FROM audit ORDER BY id"]
        self.assertEqual(split_prediction_statements([script]), expected)

        conn = sqlite3.connect(":memory:")
        self.addCleanup(conn.close)
        conn.execute("CREATE TABLE items (id INTEGER)")
        conn.execute("CREATE TABLE audit (id INTEGER)")
        result, execution_error, timeout = execute_queries(expected, ":memory:", conn)
        self.assertEqual((result, execution_error, timeout), ([(5,), (6,)], False, False))

    def test_keeps_invalid_tail_for_existing_error_handling(self):
        self.assertEqual(split_prediction_statements(["SELECT 1; BROKEN"]), ["SELECT 1;", "BROKEN"])

    def test_wrapper_scores_packed_and_split_inputs_the_same(self):
        wrapper = Path(__file__).resolve().parents[1] / "src" / "wrapper_evaluation_sqlite.py"
        statements = [
            "CREATE TABLE items (id INTEGER);",
            "INSERT INTO items VALUES (5);",
            "SELECT id FROM items",
        ]
        test_case = (
            "def test_case(pred_sqls, sol_sqls, db_path, conn, **kwargs):\n"
            "    assert len(pred_sqls) == 3\n"
            "    assert pred_query_result == [(5,)]\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db_dir = root / "databases"
            (db_dir / "sample").mkdir(parents=True)
            with sqlite3.connect(db_dir / "sample" / "sample_template.sqlite") as conn:
                conn.execute("CREATE TABLE seed (id INTEGER)")
            fixture = root / "predictions.jsonl"
            inputs = ([" ".join(statements)], statements, ["SELECT 0"])
            with fixture.open("w", encoding="utf-8") as stream:
                for index, candidate in enumerate(inputs):
                    stream.write(json.dumps({
                        "instance_id": f"synthetic_{index}",
                        "db_id": "sample",
                        "preprocess_sql": [],
                        "sol_sql": statements,
                        "pred_sqls": candidate,
                        "test_cases": [test_case],
                    }) + "\n")

            env = dict(os.environ, TMPDIR=tmp, PYTHONDONTWRITEBYTECODE="1")
            env.pop("PYTHONPATH", None)
            run = subprocess.run([
                sys.executable, str(wrapper), "--jsonl_file", str(fixture),
                "--num_threads", "1", "--db_dir", str(db_dir),
            ], cwd=root, env=env, capture_output=True, text=True, timeout=30)
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
            with (root / "predictions_simple_output_with_status.jsonl").open(encoding="utf-8") as stream:
                statuses = [json.loads(line)["status"] for line in stream]
            self.assertEqual(statuses, ["success", "success", "failed"])
            report = (root / "predictions_simple_report.txt").read_text(encoding="utf-8")
            self.assertIn("Overall Accuracy: 66.67%", report)
            self.assertIn("Number of Assertion Errors: 1", report)


if __name__ == "__main__":
    unittest.main()
