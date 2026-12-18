from pyspark.sql import SparkSession
from transformations import transform

spark = SparkSession.builder.appName("check").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

df = spark.read.csv("data/offline.csv", header=True, inferSchema=True)
df = transform(df)

df.printSchema()
df.select("id", "features", "label").show(5, truncate=False)

spark.stop()
