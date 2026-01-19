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
.appName('AlertDetection') \
.config("spark.sql.adaptive.enabled", "false") \
.config('spark.jars.packages', 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.1.2') \
.getOrCreate()

stream_df = spark \
.readStream \
.format('kafka') \
.option("kafka.bootstrap.servers", "course-kafka:9092") \
.option("subscribe", "samples-enriched") \
.option('startingOffsets', 'earliest') \
.load() \
.select(F.col('value').cast(T.StringType()))

parsed_df = stream_df \
.withColumn('parsed_json', F.from_json(F.col('value'), json_schema)) \
.select(F.col('parsed_json.*'))


filtered_df = parsed_df.filter(
    (F.col("speed") > 120) | 
    (F.col("gear") != F.col("expected_gear")) | 
    (F.col("rpm") > 6000)
)


kafka_df = filtered_df.select(
    F.to_json(F.struct("*")).alias("value")   
)


query = kafka_df \
    .writeStream \
    .format('kafka') \
    .option("kafka.bootstrap.servers", "course-kafka:9092") \
    .option("topic", "alert-data") \
    .option('checkpointLocation', 's3a://spark/checkpoints/alert-data2/') \
    .outputMode('append') \
    .trigger(processingTime='1 second') \
    .start()

query.awaitTermination()

spark.stop()