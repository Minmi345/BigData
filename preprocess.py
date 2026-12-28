# for spark to be working: https://spark.apache.org/docs/latest/api/python/getting_started/quickstart_df.html
# https://spark.apache.org/docs/latest/quick-start.html

from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
data = spark.read.text(
     "hdfs:///user/hkr/raw/2016/"
)

spark.sparkContext.setLogLevel("ERROR")

print(data)
print(type(data))

data.dtypes

data.show(20, truncate=False)

data.printSchema()

spark.stop()