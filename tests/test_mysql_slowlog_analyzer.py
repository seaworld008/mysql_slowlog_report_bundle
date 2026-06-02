import importlib.util
import tempfile
import unittest
from datetime import timezone
from pathlib import Path

import pandas as pd


MODULE_PATH = Path(__file__).resolve().parents[1] / "src" / "mysql_slowlog_analyzer.py"
spec = importlib.util.spec_from_file_location("mysql_slowlog_analyzer", MODULE_PATH)
analyzer = importlib.util.module_from_spec(spec)
spec.loader.exec_module(analyzer)


class SlowLogAnalyzerTests(unittest.TestCase):
    def write_log(self, text):
        tmp = tempfile.NamedTemporaryFile("w", encoding="utf-8", delete=False)
        tmp.write(text)
        tmp.close()
        self.addCleanup(lambda: Path(tmp.name).unlink(missing_ok=True))
        return tmp.name

    def test_loose_start_does_not_split_normal_mysql8_records(self):
        path = self.write_log(
            "# Time: 2025-06-30T08:00:01.123456+08:00\n"
            "# User@Host: app[app] @  [10.0.0.1]  Id: 123\n"
            "# Query_time: 1.2 Lock_time: 0.0 Rows_sent: 1 Rows_examined: 2 Bytes_received: 3 Bytes_sent: 4\n"
            "use prod;\n"
            "SET timestamp=1751241601;\n"
            "SELECT * FROM `users` WHERE id = 1;\n"
            "# Time: 2025-06-30T08:00:02.123456+08:00\n"
            "# User@Host: app[app] @  [10.0.0.2]  Id: 124\n"
            "# Query_time: 2.3 Lock_time: 0.0 Rows_sent: 0 Rows_examined: 5\n"
            "SELECT * FROM `orders` WHERE id = 2;\n"
        )

        _, record_starts, _ = analyzer.compute_boundaries(path, 8, loose_start=True)

        self.assertEqual(record_starts, 2)

    def test_parse_mysql8_metadata_and_extra_metrics(self):
        path = self.write_log(
            "# Time: 2025-06-30T08:00:01.123456+08:00\n"
            "# User@Host: app[app] @  [10.0.0.1]  Id: 123\n"
            "# Schema: prod  Last_errno: 0  Killed: 0\n"
            "# Query_time: 1.2 Lock_time: 0.01 Rows_sent: 1 Rows_examined: 2 Rows_affected: 3 "
            "Bytes_received: 4 Bytes_sent: 5 Start: 2025-06-30T08:00:00.000000+08:00 "
            "End: 2025-06-30T08:00:01.123456+08:00\n"
            "SET timestamp=1751241601;\n"
            "UPDATE `users` SET name = 'a' WHERE id = 1;\n"
        )

        parts = analyzer.parse_chunk((path, 0, Path(path).stat().st_size, 0, False, False, True, None))
        agg, stats = analyzer.merge_results([parts])
        df = analyzer.build_dataframe(agg)
        row = df.iloc[0]

        self.assertEqual(stats["parsed_records"], 1)
        self.assertEqual(row["db"], "prod")
        self.assertEqual(row["user_host"], "app[app] @  [10.0.0.1]  Id: 123")
        self.assertEqual(row["main_table"], "users")
        self.assertEqual(row["rows_affected_total"], 3)
        self.assertEqual(row["bytes_received_total"], 4)
        self.assertEqual(row["bytes_sent_total"], 5)
        self.assertEqual(row["first_seen"], "2025-06-30T08:00:01.123456+08:00")

    def test_mysql57_short_time_format_and_show_columns_table(self):
        path = self.write_log(
            "# Time: 250630 08:00:01\n"
            "# User@Host: root[root] @ localhost []\n"
            "# Query_time: 1.0 Lock_time: 0.0 Rows_sent: 1 Rows_examined: 10\n"
            "use prod;\n"
            "SET timestamp=1751241601;\n"
            "SHOW COLUMNS FROM `users`;\n"
        )

        parts = analyzer.parse_chunk((path, 0, Path(path).stat().st_size, 0, False, False, False, None))
        agg, _ = analyzer.merge_results([parts])
        df = analyzer.build_dataframe(agg)
        row = df.iloc[0]

        self.assertEqual(row["main_table"], "users")
        self.assertEqual(row["first_seen"][:19], "2025-06-30T08:00:01")

    def test_shard_parser_keeps_previous_use_database_context(self):
        text = (
            "use prod;\n"
            "# Time: 2025-06-30T08:00:01.123456+08:00\n"
            "# User@Host: app[app] @  [10.0.0.1]  Id: 123\n"
            "# Query_time: 1.2 Lock_time: 0.0 Rows_sent: 1 Rows_examined: 2\n"
            "SET timestamp=1751241601;\n"
            "SELECT * FROM `users` WHERE id = 1;\n"
        )
        path = self.write_log(text)
        start = text.index("# Time:")

        parts = analyzer.parse_chunk((path, start, Path(path).stat().st_size, 0, False, False, False, None))
        agg, _ = analyzer.merge_results([parts])
        df = analyzer.build_dataframe(agg)

        self.assertEqual(df.iloc[0]["db"], "prod")

    def test_unix_timestamp_parses_as_utc(self):
        dt = analyzer.parse_mysql_time("1751241601")

        self.assertEqual(dt.tzinfo, timezone.utc)

    def test_professional_report_has_expected_columns_and_advice(self):
        df = pd.DataFrame([
            {
                "fingerprint": "fp1",
                "samples": 20,
                "total_time_s": 50.0,
                "avg_time_s": 2.5,
                "p95_time_s": 5.0,
                "max_time_s": 8.0,
                "time_share_pct": 80.0,
                "count_share_pct": 66.0,
                "avg_lock_time_s": 0.0,
                "rows_examined_total": 200,
                "rows_examined_avg": 10.0,
                "rows_sent_total": 20,
                "rows_sent_avg": 1.0,
                "bytes_sent_avg": 100.0,
                "bytes_received_avg": 50.0,
                "first_seen": "2025-06-30T08:00:01+08:00",
                "last_seen": "2025-06-30T08:05:01+08:00",
                "example_query": "SHOW COLUMNS FROM `users`;",
                "norm_sql": "show columns from `users`",
                "db": "prod",
                "user_host": "app@app",
                "main_table": "users",
            },
            {
                "fingerprint": "fp2",
                "samples": 5,
                "total_time_s": 10.0,
                "avg_time_s": 2.0,
                "p95_time_s": 3.0,
                "max_time_s": 4.0,
                "time_share_pct": 20.0,
                "count_share_pct": 34.0,
                "avg_lock_time_s": 0.0,
                "rows_examined_total": 500,
                "rows_examined_avg": 100.0,
                "rows_sent_total": 5,
                "rows_sent_avg": 1.0,
                "bytes_sent_avg": 100.0,
                "bytes_received_avg": 50.0,
                "first_seen": "2025-06-30T08:00:01+08:00",
                "last_seen": "2025-06-30T08:05:01+08:00",
                "example_query": "SELECT * FROM `orders` WHERE id = 1;",
                "norm_sql": "select * from `orders` where id = ?",
                "db": "prod",
                "user_host": "app@app",
                "main_table": "orders",
            },
        ])

        report = analyzer.build_professional_topn_report(df, top=1)

        self.assertEqual(len(report), 1)
        self.assertEqual(report.iloc[0]["指纹"], "fp1")
        self.assertEqual(report.iloc[0]["问题分类"], "元数据查询高频")
        self.assertIn("SHOW COLUMNS", report.iloc[0]["优化建议"])
        self.assertIn("EXPLAIN FORMAT=JSON", report.iloc[0]["开发验证方式"])


if __name__ == "__main__":
    unittest.main()
