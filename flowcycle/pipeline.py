"""Spark batch : DataFrames, RDD, SQL, météo, anomalies et exports Parquet."""
import argparse, json, time
from .config import COLUMNS, WEATHER, paths, spark_session
def clean(raw):
    from pyspark.sql import functions as F, Window
    missing=set(COLUMNS)-set(raw.columns)
    if missing: raise ValueError(f"Schéma Citi Bike récent requis. Colonnes manquantes : {sorted(missing)}")
    d=raw.select(*COLUMNS)
    for c in COLUMNS:
        d=d.withColumn(c,F.when(F.length(F.trim(F.col(c)))>0,F.trim(F.col(c))))
    for c in ["started_at","ended_at"]: d=d.withColumn(c,F.to_timestamp(c))
    for c in ["start_lat","start_lng","end_lat","end_lng"]: d=d.withColumn(c,F.col(c).cast("double"))
    d=d.withColumn("duration_min",(F.col("ended_at").cast("long")-F.col("started_at").cast("long"))/60)
    reason=F.when(F.col("ride_id").isNull(),"missing_id").when(F.col("started_at").isNull()|F.col("ended_at").isNull(),"invalid_date").when(F.col("duration_min")<=0,"invalid_duration")
    d=d.withColumn("reject_reason",reason)
    invalid=d.filter("reject_reason is not null")
    valid=d.filter("reject_reason is null").drop("reject_reason")
    fingerprint=F.sha2(F.to_json(F.struct(*COLUMNS)),256)
    valid=valid.withColumn("_rank",F.row_number().over(Window.partitionBy("ride_id").orderBy("started_at","ended_at",fingerprint)))
    duplicates=valid.filter("_rank > 1").drop("_rank").withColumn("reject_reason",F.lit("duplicate"))
    valid=valid.filter("_rank = 1").drop("_rank")
    for c in ["start_station_id","end_station_id","start_station_name","end_station_name","rideable_type","member_casual"]:
        valid=valid.fillna("UNKNOWN",subset=[c])
    valid=valid.withColumn("hour_ts",F.date_trunc("hour","started_at")).withColumn("date",F.to_date("started_at"))
    return valid,invalid.unionByName(duplicates)
def weather_data(spark,file):
    from pyspark.sql import functions as F
    w=spark.read.option("header",True).csv(str(file))
    if not set(WEATHER)<=set(w.columns): raise ValueError("Colonnes météo invalides")
    w=w.select(F.date_trunc("hour",F.to_timestamp("datetime")).alias("hour_ts"),*[F.col(c).cast("double").alias(c) for c in WEATHER[1:]])
    return w.filter("hour_ts is not null").groupBy("hour_ts").agg(*[F.avg(c).alias(c) for c in WEATHER[1:]])
def save(df,out,name):
    df.write.mode("overwrite").parquet(str(out/name))
def run(dataset):
    from pyspark.sql import functions as F
    raw,out=paths(dataset); out.mkdir(parents=True,exist_ok=True); spark=spark_session("FlowCycle batch")
    spark.sparkContext.setLogLevel("WARN"); t=time.perf_counter()
    try:
        # Vérifie chaque en-tête pour éviter un mélange silencieux de schémas.
        import csv
        files=sorted((raw/"trips").glob("*.csv"))
        if not files: raise FileNotFoundError("Générer ou télécharger les données avant le batch.")
        headers=[]
        for f in files:
            with f.open(encoding="utf-8-sig",newline="") as stream: headers.append(next(csv.reader(stream)))
        if any(h!=headers[0] for h in headers) or not set(COLUMNS)<=set(headers[0]):
            raise ValueError("En-têtes différents ou anciens : utiliser des CSV modernes compatibles.")
        inp=spark.read.option("header",True).option("enforceSchema",False).csv([str(f) for f in files])
        d,rejects=clean(inp); d=d.cache(); rejects=rejects.cache()
        n=d.count(); rejected=rejects.groupBy("reject_reason").count().collect()
        if not n: raise ValueError("Aucun trajet exploitable.")
        save(d,out,"clean_trips"); save(rejects,out,"rejected")
        w=weather_data(spark,raw/"weather.csv")
        df=d.join(w,"hour_ts","left").cache()
        # Spark SQL : cube de consultation (agrégats additifs ; moyenne pondérée au dashboard).
        df.createOrReplaceTempView("trips")
        cube=spark.sql("""SELECT date,hour_ts,start_station_id,member_casual,rideable_type,
                 COUNT(*) AS trips,SUM(duration_min) AS total_minutes
                 FROM trips GROUP BY date,hour_ts,start_station_id,member_casual,rideable_type""")
        save(cube,out,"cube")
        stations=d.groupBy("start_station_id").agg(F.min("start_station_name").alias("station_name"),F.avg("start_lat").alias("lat"),F.avg("start_lng").alias("lng"),F.count("*").alias("trips"))
        save(stations,out,"stations")
        # RDD : map et reduceByKey, comparaison au résultat DataFrame.
        rdd_counts=dict(d.select("member_casual").rdd.map(lambda r:(r[0],1)).reduceByKey(lambda a,b:a+b).collect())
        df_counts={r[0]:r[1] for r in d.groupBy("member_casual").count().collect()}
        assert rdd_counts==df_counts, "Désaccord RDD/DataFrames"
        # Série horaire complète : zéro pour les heures sans trajets, hors heures de bord incomplètes.
        hourly=d.groupBy("hour_ts").agg(F.count("*").alias("trips"))
        bound_df=hourly.agg(F.min("hour_ts").alias("lo"),F.max("hour_ts").alias("hi"))
        bounds=bound_df.select(F.date_format("lo","yyyy-MM-dd HH:mm:ss").alias("lo"),F.date_format("hi","yyyy-MM-dd HH:mm:ss").alias("hi")).first()
        grid=bound_df.select(F.explode(F.sequence("lo","hi",F.expr("interval 1 hour"))).alias("hour_ts"))
        series=grid.join(hourly,"hour_ts","left").fillna(0,subset=["trips"]).join(w,"hour_ts","left")
        save(series,out,"hourly")
        # Anomalies descriptives, non prédictives : seuil P99 global et z-score des heures actives par station.
        q99=d.approxQuantile("duration_min",[.99],.001)[0]
        anomalies=d.filter(F.col("duration_min")>q99).select("ride_id","started_at","start_station_id","duration_min").withColumn("reason",F.lit("Durée > P99 global"))
        save(anomalies,out,"trip_anomalies")
        sh=d.groupBy("start_station_id","hour_ts").count().withColumnRenamed("count","trips")
        stats=sh.groupBy("start_station_id").agg(F.avg("trips").alias("mean"),F.stddev_samp("trips").alias("sd"),F.count("*").alias("active_hours"))
        station_alerts=sh.join(stats,"start_station_id").filter("active_hours >= 5 AND sd > 0").withColumn("z",(F.col("trips")-F.col("mean"))/F.col("sd")).filter("abs(z) >= 3")
        save(station_alerts,out,"station_anomalies")
        # Graphe orienté, poids = nombre de trajets.
        edges=d.filter("start_station_id != 'UNKNOWN' AND end_station_id != 'UNKNOWN'").groupBy("start_station_id","end_station_id").count().withColumnRenamed("count","weight")
        edges.write.mode("overwrite").option("header",True).csv(str(out/"edges_csv"))
        save(edges,out,"edges")
        missing_weather=df.filter("temperature_2m is null OR precipitation is null OR cloud_cover is null").count()
        meta={"dataset":dataset,"valid":n,"rejected":{r[0]:r[1] for r in rejected},"raw_rows":n+sum(r[1] for r in rejected),"missing_weather_trips":missing_weather,"rdd_counts":rdd_counts,"rdd_equals_dataframe":True,"duration_p99_min":q99,"batch_seconds":round(time.perf_counter()-t,2),"first_hour":str(bounds.lo),"last_hour":str(bounds.hi),"spark_version":spark.version}
        (out/"quality.json").write_text(json.dumps(meta,indent=2)); print(json.dumps(meta,indent=2))
    finally: spark.stop()
if __name__=="__main__":
    p=argparse.ArgumentParser(); p.add_argument("--dataset",default="demo",choices=["demo","real"]); run(p.parse_args().dataset)
