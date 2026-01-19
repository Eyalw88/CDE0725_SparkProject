from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
import time


source_schema = StructType([
    StructField("car_id", IntegerType(), False),
    StructField("driver_id", IntegerType(), False),
    StructField("model_id", IntegerType(), False),
    StructField("color_id", IntegerType(), False)
 
])

spark = SparkSession \
.builder \
.master("local") \
.appName('DataGenerator') \
.config("spark.sql.adaptive.enabled", "false") \
.config('spark.jars.packages', 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.1.2') \
.getOrCreate()

s3_path = "s3a://spark/data/dims/cars/"

df_source = spark.read \
    .format("parquet") \
    .schema(source_schema) \
    .option("maxFilesPerTrigger", 1) \
    .load(s3_path)


while True:
    select_df = df_source.select(
        F.expr("uuid()").alias("event_id"),          
        F.current_timestamp().alias("event_time"),     
        F.col("car_id").alias("car_id"),
        ((F.rand() * 200)).cast("int").alias("speed"),
        ((F.rand() * 8000)).cast("int").alias("rpm"),
        ((F.rand() * 7) + 1).cast("int").alias("gear")
    )


    kafka_df = select_df.select(
        F.to_json(F.struct("*")).alias("value")   
    )



    kafka_df.write \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "course-kafka:9092") \
        .option("topic", "CarsInfo") \
        .save()

    time.sleep(1)