from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

spark = SparkSession.\
        builder.\
        appName("ModelCreation").\
        getOrCreate()


schema = StructType([
    StructField("model_id", IntegerType(), False),
    StructField("car_brand", StringType(), False),
    StructField("car_model", StringType(), False)
])

data = [
    (1,"Mazda", "3"),
    (2,"Mazda", "6"),
    (3,"Toyota", "Corolla"),
    (4,"Hyundai", "i20"),
    (5,"Kia", "Sportage"),
    (6,"Kia", "Rio"),
    (7,"Kia", "Picanto")
]

df = spark.createDataFrame(data, schema)
#df.show()

s3_path = "s3a://spark/data/dims/car_models/"
df.write.parquet(s3_path, mode='overwrite')