from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

json_schema = T.StructType([
T.StructField('car_id', T.IntegerType()),
T.StructField('event_id', T.StringType()),
T.StructField('event_time', T.TimestampType()),
T.StructField('speed', T.IntegerType()),
T.StructField('rpm', T.IntegerType()),
T.StructField('gear', T.IntegerType()),
T.StructField('driver_id', T.IntegerType()),
T.StructField('car_brand', T.StringType()),
T.StructField('car_model', T.IntegerType()),
T.StructField('color_name', T.StringType()),
T.StructField('expected_gear', T.IntegerType())
])

spark = SparkSession \
.builder \
.master("local") \
.appName("AlertCounter") \
.config("spark.sql.adaptive.enabled", "false") \
.config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.1.2") \
.getOrCreate()

stream_df = spark \
.readStream \
.format("kafka") \
.option("kafka.bootstrap.servers", "course-kafka:9092") \
.option("subscribe", "alert-data") \
.option("startingOffsets", "earliest") \
.load() \
.select(F.col("value").cast(T.StringType()))

parsed_df = stream_df \
.withColumn('parsed_json', F.from_json(F.col('value'), json_schema)) \
.select(F.col('parsed_json.*'))\
.filter(F.col("event_time") > F.current_timestamp() - F.expr("INTERVAL 15 MINUTES") )

agg_df = parsed_df.agg(
    F.count("*").alias("num_of_rows"),
    F.count(F.when(F.col("color_name") == "Black", True)).alias("num_of_black"),
    F.count(F.when(F.col("color_name") == "White", True)).alias("num_of_white"),
    F.count(F.when(F.col("color_name") == "Silver", True)).alias("num_of_silver"),
    F.max("speed").alias("maximum_speed"),
    F.max("gear").alias("maximum_gear"),
    F.max("rpm").alias("maximum_rpm")
)

query = agg_df.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", "false") \
    .start()

query.awaitTermination()