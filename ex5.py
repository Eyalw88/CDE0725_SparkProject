from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

json_schema = T.StructType([
T.StructField('event_id', T.StringType()),
T.StructField('event_time', T.TimestampType()),
T.StructField('car_id', T.IntegerType()),
T.StructField('speed', T.IntegerType()),
T.StructField('rpm', T.IntegerType()),
T.StructField('gear', T.IntegerType()),
])

spark = SparkSession \
.builder \
.master("local") \
.appName('DataEnrichment') \
.config("spark.sql.adaptive.enabled", "false") \
.config('spark.jars.packages', 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.1.2') \
.getOrCreate()

stream_df = spark \
.readStream \
.format('kafka') \
.option("kafka.bootstrap.servers", "course-kafka:9092") \
.option("subscribe", "CarsInfo") \
.option('startingOffsets', 'earliest') \
.load() \
.select(F.col('value').cast(T.StringType()))

parsed_df = stream_df \
.withColumn('parsed_json', F.from_json(F.col('value'), json_schema)) \
.select(F.col('parsed_json.*'))

car_models_df = spark.read.parquet('s3a://spark/data/dims/car_models/')
car_models_df.cache()

car_colors_df = spark.read.parquet('s3a://spark/data/dims/car_colors/')
car_colors_df.cache()

cars_df = spark.read.parquet('s3a://spark/data/dims/cars/')
cars_df.cache()



combine_df = cars_df.join(car_models_df, "model_id")\
                    .join(car_colors_df, "color_id")

final_df = parsed_df.alias("pdf").join(combine_df,"car_id")\
.select("pdf.*",
    F.col("driver_id"),
    F.col("car_brand"),
    F.col("car_model"),
    F.col("color_name"),
    F.round(F.col("pdf.speed") / 30).cast("int").alias("expected_gear")
)

kafka_df = final_df.select(
    F.to_json(F.struct("*")).alias("value")   
)


query = kafka_df \
    .writeStream \
    .format('kafka') \
    .option("kafka.bootstrap.servers", "course-kafka:9092") \
    .option("topic", "samples-enriched") \
    .option('checkpointLocation', 's3a://spark/checkpoints/SamplesEnriched2/') \
    .outputMode('append') \
    .trigger(processingTime='1 second') \
    .start()

query.awaitTermination()

spark.stop()




 

