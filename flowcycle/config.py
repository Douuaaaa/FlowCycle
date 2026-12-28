from pathlib import Path
import os
ROOT = Path(__file__).resolve().parents[1]
COLUMNS = ["ride_id","rideable_type","started_at","ended_at","start_station_name",
           "start_station_id","end_station_name","end_station_id","start_lat",
           "start_lng","end_lat","end_lng","member_casual"]
WEATHER = ["datetime","temperature_2m","precipitation","cloud_cover"]
def paths(dataset):
    if dataset not in ("demo","real"): raise ValueError("dataset inconnu")
    return ROOT/"data"/"raw"/dataset, ROOT/"outputs"/dataset
def spark_session(name):
    from pyspark.sql import SparkSession
    return (SparkSession.builder.appName(name).master(os.getenv("SPARK_MASTER","local[2]"))
        .config("spark.sql.session.timeZone","America/New_York")
        .config("spark.sql.parquet.outputTimestampType","TIMESTAMP_MICROS")
        .config("spark.sql.shuffle.partitions",os.getenv("SPARK_PARTITIONS","8"))
        .config("spark.ui.enabled","false").config("spark.sql.ansi.enabled","false")
        .getOrCreate())
