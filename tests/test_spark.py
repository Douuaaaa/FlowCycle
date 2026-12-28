import importlib.util,unittest
from flowcycle.config import COLUMNS,spark_session
@unittest.skipUnless(importlib.util.find_spec("pyspark"),"PySpark non installé")
class SparkTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark=spark_session("FlowCycle tests")
    @classmethod
    def tearDownClass(cls):cls.spark.stop()
    def test_clean(self):
        from flowcycle.pipeline import clean
        r=["R1","classic_bike","2024-01-01 08:00:00","2024-01-01 08:10:00","A","A","B","B","40","-74","41","-73","member"]
        bad=r.copy();bad[0]="R2";bad[3]="invalid"
        negative=r.copy();negative[0]="R3";negative[3]="2024-01-01 07:00:00"
        d,reject=clean(self.spark.createDataFrame([r,r,bad,negative],COLUMNS))
        self.assertEqual(d.count(),1);self.assertEqual(d.first().duration_min,10)
        self.assertEqual({r.reject_reason:r["count"] for r in reject.groupBy("reject_reason").count().collect()},{"duplicate":1,"invalid_date":1,"invalid_duration":1})
if __name__=="__main__":unittest.main()
