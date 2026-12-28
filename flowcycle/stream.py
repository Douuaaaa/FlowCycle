"""Structured Streaming : dédoublonnage par trajet et fenêtres horaires par micro-lot."""
import argparse, json, os, time
from .config import paths,spark_session
def run(dataset,once):
    from pyspark.sql import functions as F
    _,out=paths(dataset); inbox=out/"stream_in"; results=out/"stream_results"
    inbox.mkdir(parents=True,exist_ok=True);results.mkdir(exist_ok=True)
    q99=json.loads((out/"quality.json").read_text())["duration_p99_min"]
    spark=spark_session("FlowCycle streaming");spark.sparkContext.setLogLevel("WARN")
    try:
        # Etat borné par le volume du rejeu. Pas de watermark donc pas d'abandon tardif.
        stream=(spark.readStream.schema("ride_id string, started_at string, start_station_id string, duration_min double")
           .option("maxFilesPerTrigger",1).json(str(inbox))
           .withColumn("started_at",F.to_timestamp("started_at"))
           .filter("ride_id is not null and started_at is not null and duration_min > 0")
           .dropDuplicates(["ride_id"]))
        def write_batch(batch,batch_id):
            t=time.perf_counter()
            # Un fichier par micro-lot, remplacé atomiquement en cas de retry.
            grouped=(batch.groupBy(F.date_format("started_at","yyyy-MM-dd HH:00:00").alias("hour"),"start_station_id")
                .agg(F.count("*").alias("trips"),F.sum(F.when(F.col("duration_min")>q99,1).otherwise(0)).alias("alerts")).collect())
            payload={"batch_id":batch_id,"processed_seconds":round(time.perf_counter()-t,3),"rows":[r.asDict() for r in grouped]}
            tmp=results/f".batch_{batch_id}.tmp";tmp.write_text(json.dumps(payload));os.replace(tmp,results/f"batch_{batch_id:08}.json")
            print(f"Micro-lot {batch_id}: {sum(r['trips'] for r in payload['rows'])} trajets",flush=True)
        writer=(stream.writeStream.outputMode("append").foreachBatch(write_batch)
              .option("checkpointLocation",str(out/"checkpoint")))
        query=(writer.trigger(availableNow=True) if once else writer.trigger(processingTime="3 seconds")).start()
        query.awaitTermination()
    finally: spark.stop()
if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("--dataset",choices=["demo","real"],default="demo");p.add_argument("--once",action="store_true");a=p.parse_args();run(a.dataset,a.once)
