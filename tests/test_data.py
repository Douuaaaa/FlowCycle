import csv,datetime as dt,json,unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from flowcycle.data import demo
from flowcycle.config import COLUMNS
class DemoTest(unittest.TestCase):
    def test_generation(self):
        with TemporaryDirectory() as tmp:
            root=Path(tmp)
            with patch("flowcycle.data.paths",return_value=(root,root)):
                demo(days=7,scale=1,seed=42)
                first=(root/"trips"/"demo.csv").read_bytes()
                demo(days=7,scale=1,seed=42)
                self.assertEqual(first,(root/"trips"/"demo.csv").read_bytes())
            with (root/"trips"/"demo.csv").open() as f:
                reader=csv.DictReader(f);self.assertEqual(reader.fieldnames,COLUMNS);rows=list(reader)
            meta=json.loads((root/"source.json").read_text())
            self.assertEqual(len(rows),meta["generated_valid"]+2)
            self.assertEqual(rows[-2]["ride_id"],rows[0]["ride_id"])
            self.assertEqual(rows[-1]["ended_at"],"not-a-date")
            self.assertEqual(len(set(r["ride_id"] for r in rows)),len(rows)-1)
            with (root/"weather.csv").open() as f:self.assertEqual(len(list(csv.DictReader(f))),7*24)
if __name__=="__main__":unittest.main()
