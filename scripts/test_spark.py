
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Project1_Spark_Test")
    .master("local[1]")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

data = [
    (1, "Laptop", 50000),
    (2, "Mobile", 20000),
    (3, "Tablet", 30000)
]

columns = ["product_id", "product_name", "price"]

df = spark.createDataFrame(data, columns)

print("SPARK STARTED SUCCESSFULLY")
df.show()

spark.stop()
