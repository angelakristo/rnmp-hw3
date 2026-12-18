import argparse
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, DoubleType
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array

from transformations import transform, FEATURE_COLS

MODEL_PATH = "models/best_model"
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--offset", default="latest", choices=["earliest", "latest"])
    p.add_argument("--checkpoint", default="checkpoints/online")
    return p.parse_args()


def build_schema():
    fields = [StructField("id", IntegerType())]
    fields += [StructField(c, DoubleType()) for c in FEATURE_COLS]
    return StructType(fields)


def main():
    args = parse_args()

    spark = (
        SparkSession.builder
        .appName("diabetes-online")
        .master("local[*]")
        .config("spark.jars.packages", KAFKA_PACKAGE)
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    model = PipelineModel.load(MODEL_PATH)
    print(f"Model loaded from {MODEL_PATH}")

    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribe", "health_data")
        .option("startingOffsets", args.offset)
        .load()
    )

    records = (
        raw.select(F.from_json(F.col("value").cast("string"), build_schema()).alias("data"))
        .select("data.*")
    )

    features = transform(records)
    predictions = model.transform(features)

    enriched = predictions.select(
        "id",
        *FEATURE_COLS,
        F.col("prediction").cast("int").alias("prediction"),
        F.round(vector_to_array("probability")[1], 4).alias("probability_diabetes"),
    )

    output = enriched.select(
        F.col("id").cast("string").alias("key"),
        F.to_json(F.struct(*enriched.columns)).alias("value"),
    )

    kafka_query = (
        output.writeStream
        .format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("topic", "health_data_predicted")
        .option("checkpointLocation", args.checkpoint)
        .outputMode("append")
        .start()
    )

    console_query = (
        enriched.select("id", "prediction", "probability_diabetes")
        .writeStream
        .format("console")
        .option("truncate", False)
        .outputMode("append")
        .start()
    )

    print("Streaming started: health_data -> health_data_predicted (Ctrl + C to stop)")
    try:
        while kafka_query.isActive:
            time.sleep(1)
    except KeyboardInterrupt:
        print("Stopping...")
        kafka_query.stop()
        console_query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
