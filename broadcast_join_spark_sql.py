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

# Load the data
df_large = spark.read.csv("customers.csv", header=True, inferSchema=True)
df_small = spark.read.csv("country_codes.csv", header=True, inferSchema=True)

# --- Spark SQL Implementation ---

# 1. Register DataFrames as Temporary Views
df_large.createOrReplaceTempView("large_table")
df_small.createOrReplaceTempView("small_table")

import time

# Start the timer
start = time.perf_counter()

# 2. Use the BROADCAST hint in the SQL query
# This tells Spark to broadcast 'small_table' specifically
join_df = spark.sql("""
    SELECT /*+ BROADCAST(small_table) */ 
        l.*, s.* FROM large_table l
    JOIN small_table s ON l.country_code = s.country_code
""")

# Execute and view results
join_df.count()
print()
# join_df.show(5)
# End the timer
end = time.perf_counter()
print(f"Broadcast Spark SQL Join Time: {end - start:.4f} seconds")
input("Waiting ...")

spark.stop()