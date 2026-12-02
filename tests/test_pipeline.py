import shutil
import tempfile
import unittest
from pathlib import Path

from pipeline import local_spark, run_pipeline


class PipelineTests(unittest.TestCase):
    def test_quality_metrics_and_replay(self):
        spark = local_spark()
        spark.sparkContext.setLogLevel("ERROR")
        try:
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                inbox = root / "inbox"
                inbox.mkdir()
                fixture = Path(__file__).resolve().parents[1] / "samples" / "events.jsonl"
                shutil.copyfile(fixture, inbox / "first.jsonl")
                output = root / "data"

                def run():
                    rows = spark.readStream.text(str(inbox)).selectExpr("value AS payload")
                    run_pipeline(spark, rows, output)

                def table(name):
                    return spark.read.format("delta").load(str(output / name))

                run()
                self.assertEqual(table("bronze").count(), 5)
                self.assertEqual(table("silver").count(), 3)
                self.assertEqual(
                    table("quarantine").select("error_reason").first()[0], "invalid_amount"
                )
                metrics = table("gold").collect()
                self.assertEqual(len(metrics), 1)
                self.assertEqual(
                    tuple(metrics[0][key] for key in (
                        "purchase_count", "refund_count", "gross_cents", "refund_cents", "net_cents"
                    )),
                    (2, 1, 2050, 250, 1800),
                )

                (inbox / "retry.jsonl").write_text(fixture.read_text().splitlines()[0] + "\n")
                run()
                self.assertEqual(table("bronze").count(), 6)
                self.assertEqual(table("silver").count(), 3)
                self.assertEqual(table("quarantine").count(), 1)
                self.assertEqual(table("gold").first().net_cents, 1800)
        finally:
            spark.stop()
