"""Prévision de demande horaire avec Spark MLlib, division chronologique."""
import argparse,json
from .config import paths,spark_session
def features(df):
    from pyspark.sql import functions as F
    return (df.withColumn("hour",F.hour("hour_ts"))
            .withColumn("dow",F.dayofweek("hour_ts"))
            .withColumn("weekend",F.when(F.col("dow").isin(1,7),1).otherwise(0))
            .withColumn("hour_sin",F.sin(F.col("hour")*6.28318530718/24))
            .withColumn("hour_cos",F.cos(F.col("hour")*6.28318530718/24)))
def run(dataset):
    from pyspark.sql import functions as F
    from pyspark.ml import Pipeline
    from pyspark.ml.feature import VectorAssembler
    from pyspark.ml.regression import RandomForestRegressor
    from pyspark.ml.evaluation import RegressionEvaluator
    _,out=paths(dataset); spark=spark_session("FlowCycle MLlib")
    spark.sparkContext.setLogLevel("WARN")
    try:
        all_hours=spark.read.parquet(str(out/"hourly"))
        bounds=all_hours.agg(F.min("hour_ts").alias("lo"),F.max("hour_ts").alias("hi"))
        # Exclut les deux heures frontières, potentiellement incomplètes.
        full=all_hours.crossJoin(bounds).filter("hour_ts > lo AND hour_ts < hi").drop("lo","hi")
        full=features(full.dropna(subset=["temperature_2m","precipitation","cloud_cover"])).cache()
        n=full.count()
        if n<72: raise ValueError("Au moins 72 heures complètes avec météo requises.")
        cut=full.orderBy("hour_ts").select("hour_ts").limit(int(n*.8)+1).agg(F.date_format(F.max("hour_ts"),"yyyy-MM-dd HH:mm:ss")).first()[0]
        # Compare timestamps via epoch côté Spark, évite interprétation locale Python.
        cutoff=full.orderBy("hour_ts").limit(int(n*.8)+1).agg(F.max("hour_ts").alias("cut"))
        split=full.crossJoin(cutoff)
        train=split.filter("hour_ts < cut").drop("cut"); test=split.filter("hour_ts >= cut").drop("cut")
        cols=["hour","dow","weekend","hour_sin","hour_cos","temperature_2m","precipitation","cloud_cover"]
        model=Pipeline(stages=[VectorAssembler(inputCols=cols,outputCol="features"),RandomForestRegressor(labelCol="trips",numTrees=40,maxDepth=7,seed=42)]).fit(train)
        pred=model.transform(test).withColumn("prediction",F.greatest(F.lit(0.0),F.col("prediction")))
        baseline=train.groupBy("hour").agg(F.avg("trips").alias("baseline"))
        fallback=train.agg(F.avg("trips")).first()[0]
        pred=pred.join(baseline,"hour","left").fillna(float(fallback),subset=["baseline"]).cache()
        def eval_col(col,metric):
            return RegressionEvaluator(labelCol="trips",predictionCol=col,metricName=metric).evaluate(pred)
        metrics={"train_hours":train.count(),"test_hours":test.count(),"cutoff":str(cut),"mae":eval_col("prediction","mae"),"rmse":eval_col("prediction","rmse"),"r2":eval_col("prediction","r2"),"baseline_mae":eval_col("baseline","mae"),"baseline_rmse":eval_col("baseline","rmse"),"note":"Test chronologique avec météo historique observée ; pas une validation avec météo prévue."}
        pred.select("hour_ts","trips","prediction","baseline").write.mode("overwrite").parquet(str(out/"predictions"))
        # Scénario futur de 24 h : répéter la dernière météo complète pour chaque heure.
        latest=all_hours.agg(F.max("hour_ts").alias("last"))
        future=latest.select(F.explode(F.sequence(F.col("last")+F.expr("interval 1 hour"),F.col("last")+F.expr("interval 24 hours"),F.expr("interval 1 hour"))).alias("hour_ts"))
        last_weather=full.orderBy(F.desc("hour_ts")).limit(1).select("temperature_2m","precipitation","cloud_cover")
        fc=model.transform(features(future.crossJoin(last_weather))).select("hour_ts",F.greatest(F.lit(0.0),F.col("prediction")).alias("prediction"))
        fc.write.mode("overwrite").parquet(str(out/"forecast"))
        model.write().overwrite().save(str(out/"model"))
        (out/"ml_metrics.json").write_text(json.dumps(metrics,indent=2)); print(json.dumps(metrics,indent=2))
    finally: spark.stop()
if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("--dataset",choices=["demo","real"],default="demo");run(p.parse_args().dataset)
