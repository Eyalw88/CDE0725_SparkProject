from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

spark = SparkSession.\
        builder.\
        appName("ColorCreation").\
        getOrCreate()


schema = StructType([
    StructField("color_id", IntegerType(), False),
    StructField("color_name", StringType(), False)
 
])

data = [
    (1,"Black"),
    (2,"Red"),
    (3,"Gray"),
    (4,"White"),
    (5,"Green"),
    (6,"Blue"),
    (7,"Pink")
]

df = spark.createDataFrame(data, schema)
#df.show()

s3_path = "s3a://spark/data/dims/car_colors/"
df.write.parquet(s3_path, mode='overwrite')