import json
import unittest
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory

from pipeline import ingest, session, validate


class PipelineTest(unittest.TestCase):
    def test_replays_and_rejection(self):
        spark = session()
        self.addCleanup(spark.stop)
        spark.sparkContext.setLogLevel("ERROR")
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            start, fix = Path("examples/start.json"), Path("examples/fix.json")
            deliveries = [start, start, fix, fix, start]
            for path, total in zip(deliveries, [50, 50, 60, 60, 60], strict=True):
                weekly = ingest(spark, root, path)
                self.assertEqual(weekly, {"2025-01-06": total})
                self.assertNotIn("2025-01-20", weekly)
                table = spark.read.format("delta").load(str(root / "workouts"))
                self.assertCountEqual([r.workout_id for r in table.collect()], ["A", "B"])

            bad = root / "invalid.json"
            bad.write_bytes(start.read_bytes().replace(b'"minutes":20', b'"minutes":0'))
            with self.assertRaisesRegex(ValueError, "Invalid duration"):
                ingest(spark, root, bad)
            self.assertEqual(Counter(p.read_bytes() for p in (root / "raw").iterdir()),
                             Counter(p.read_bytes() for p in deliveries + [bad]))

    def test_duplicates_within_batch(self):
        rows = json.loads(Path("examples/fix.json").read_text())
        rows += json.loads(Path("examples/start.json").read_text())
        result = validate(json.dumps(rows * 2))
        self.assertEqual([(r[0], r[2]) for r in result], [("A", 40), ("B", 20)])
