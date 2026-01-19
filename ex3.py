import random
from pyspark.sql import SparkSession,Row
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

s3_path = "s3a://spark/data/dims/cars/cars.csv"
spark = SparkSession.\
        builder.\
        appName("CarsGenerator").\
        getOrCreate()


schema = StructType([
    StructField("car_id", IntegerType(), False),
    StructField("driver_id", IntegerType(), False),
    StructField("model_id", IntegerType(), False),
    StructField("color_id", IntegerType(), False)
 
])

df = spark.range(20)
df_final = df.withColumn("car_id",((F.rand() * 8999999) + 1000000).cast("int")).\
              withColumn("driver_id",((F.rand() * 899999999) + 100000000).cast("int")).\
              withColumn("model_id",((F.rand() * 7) + 1).cast("int")).\
              withColumn("color_id",((F.rand() * 7) + 1).cast("int"))
df_final = df_final.drop("id")

df_s = spark.createDataFrame(df_final.rdd, schema)
#df_s.show()

s3_path = "s3a://spark/data/dims/cars/"
df_s.write.parquet(s3_path, mode='overwrite')


