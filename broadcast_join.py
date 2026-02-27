from pyspark.sql import SparkSession
from pyspark.sql.functions import broadcast

spark = SparkSession \
    .builder \
    .appName("Broadcast Join Demo") \
    .master("local[3]") \
    .config("spark.sql.shuffle.partitions", 3) \
    .config("spark.sql.adaptive.enabled", False) \
    .getOrCreate()

print(spark)

df_large = spark.read.csv("customers.csv", header=True, inferSchema=True)
df_small = spark.read.csv("country_codes.csv", header=True, inferSchema=True)

import time

# Start the timer
start = time.perf_counter()
join_expr = df_large.country_code == df_small.country_code
join_df = df_large.join(broadcast(df_small), join_expr, "inner")

join_df.count()
print()
# join_df.show(5)
# End the timer and calculate duration
end = time.perf_counter()
print(f"Broadcast Join Execution Time: {end - start:.4f} seconds")
input("Waiting ...")

spark.stop()
