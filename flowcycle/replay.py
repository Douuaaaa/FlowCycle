"""Rejeu contrôlé d'un préfixe de l'historique, fichiers JSONL atomiques."""
import argparse, json, os, time, uuid
from .config import paths,spark_session
def run(dataset,limit,chunk,delay):
    from pyspark.sql import functions as F
    if min(limit,chunk)<1 or delay<0: raise ValueError("Paramètres invalides")
    _,out=paths(dataset); inbox=out/"stream_in"; inbox.mkdir(parents=True,exist_ok=True)
    spark=spark_session("FlowCycle replay");spark.sparkContext.setLogLevel("WARN")
    try:
        rows=(spark.read.parquet(str(out/"clean_trips")).orderBy("started_at","ride_id").limit(limit)
            .select("ride_id",F.date_format("started_at","yyyy-MM-dd HH:mm:ss").alias("started_at"),"start_station_id","duration_min").toLocalIterator())
        buf=[]
        def emit(rows):
            tag=uuid.uuid4().hex
            temp=out/f".{tag}.tmp"; dest=inbox/f"{tag}.json"
            temp.write_text("\n".join(json.dumps(r,ensure_ascii=False) for r in rows)+"\n")
            os.replace(temp,dest);print(f"{len(rows)} trajets déposés : {dest.name}",flush=True)
        for r in rows:
            buf.append(r.asDict())
            if len(buf)==chunk: emit(buf);buf=[];time.sleep(delay)
        if buf: emit(buf)
    finally: spark.stop()
if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("--dataset",choices=["demo","real"],default="demo");p.add_argument("--limit",type=int,default=2000);p.add_argument("--chunk",type=int,default=250);p.add_argument("--delay",type=float,default=2);a=p.parse_args();run(a.dataset,a.limit,a.chunk,a.delay)
