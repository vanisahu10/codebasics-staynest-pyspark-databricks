# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # StayNest - Session 6 Assignment (PySpark Deep Dive)
# MAGIC Work through the 8 tasks below in order. Read the Assignment Questions PDF for the
# MAGIC full detail and acceptance criteria. Fill in each `# TODO` cell, run it, and keep the
# MAGIC output visible. Run on Databricks Free Edition (serverless).

# COMMAND ----------

# MAGIC %md
# MAGIC ## Section 0 - Setup (already done for you)
# MAGIC Upload `bookings.csv`, `hotels.csv`, `customers.csv` to a Volume, then set `BASE`
# MAGIC to that path and run this cell. Counts should be 12000 / 200 / 2000.

# COMMAND ----------

# Point BASE at YOUR Volume path
BASE = "/Volumes/workspace/default/staynest"

print(spark.version)

read_csv = lambda name: (spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(f"{BASE}/{name}.csv"))

bookings_df   = read_csv("bookings")
hotels_df     = read_csv("hotels")
customers_df  = read_csv("customers")

print(f"bookings: {bookings_df.count()}, "
      f"hotels: {hotels_df.count()}, "
      f"customers: {customers_df.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 1 - Read and inspect
# MAGIC Show the schema, a few sample rows, the row count, and summary stats for the
# MAGIC numeric columns of `bookings_df`.

# COMMAND ----------

# TODO: printSchema, show(5), count, describe(...)
bookings_df.printSchema()
bookings_df.show(5)
bookings_df.count()
bookings_df.describe().show()


# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 2 - Select and filter
# MAGIC From `bookings_df`, select a few useful columns and return the **completed**
# MAGIC bookings with `amount` over 10000 in the cities Goa or Mumbai. Use `col()`, combine
# MAGIC conditions with `&`, and use `.isin(...)`.

# COMMAND ----------

# TODO
from pyspark.sql.functions import col
dfnew = bookings_df.select(col("city"),col("amount"),col("status")).filter(
    (col("status") == "completed") & 
    (col("amount")> 10000) & 
    (col("city").isin("Goa","Mumbai"))).show()


# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 3 - Derived columns
# MAGIC Add: `amount_with_gst` (amount plus 12% tax), a `value_tier`
# MAGIC (premium / standard / budget) using `when`/`otherwise`, and a `booking_month`
# MAGIC from `booking_date`.

# COMMAND ----------

# 
from pyspark.sql.functions import col, when, month

df_new_cols = bookings_df.withColumn(
    "amount_with_gst",
    col("amount") + (0.12 * col("amount"))
)

df_new_col1 = df_new_cols.withColumn(
    "value_tier",
    when(col("amount") > 12000, "premium").otherwise("standard")
)

df_new_col2 = df_new_col1.withColumn(
    "booking_month",
    month(col("booking_date"))
)

df_new_col2.show(5)


# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 4 - Aggregations
# MAGIC For **completed** bookings, group by `city` and return: number of bookings, total
# MAGIC revenue, average amount, biggest booking, and the count of unique customers.
# MAGIC Order by revenue, highest first.

# COMMAND ----------

# TODO
from pyspark.sql.functions import col, count, sum, avg, max, countDistinct

dfnew = (
    bookings_df
    .filter(col("status") == "completed")
    .groupBy("city")
    .agg(
        count("booking_id").alias("total_bookings"),
        sum(col("amount") * col("nights")).alias("total_revenue"),
        avg("amount").alias("average_amount"),
        max(col("amount") * col("nights")).alias("biggest_booking"),
        countDistinct("customer_id").alias("unique_customers")
    )
    .orderBy(col("total_revenue").desc())
)

dfnew.show()




# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 5 - Joins
# MAGIC Inner-join bookings to hotels to enrich each booking. Do a left join too. Use
# MAGIC `left_anti` to check for orphaned bookings (expect 0). Then do a three-way join
# MAGIC with customers.

# COMMAND ----------

# TODO
# hotels_df.show(5)
# bookings_df.show(5)
inner_join_df =bookings_df.join(
    hotels_df,
    bookings_df.hotel_id == hotels_df.hotel_id,
    "inner"
).show(5)
left_join_df = bookings_df.join(
    hotels_df,
    bookings_df.hotel_id == hotels_df.hotel_id,
    "left"
)

left_join_df.show(5)
orphaned_bookings = bookings_df.join(
    hotels_df,
    bookings_df.hotel_id == hotels_df.hotel_id,
    "left_anti"
)

orphan_count = orphaned_bookings.count()

print("Orphaned bookings:", orphan_count)


# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 6 - Spark SQL + a window function
# MAGIC Register temp views and use `spark.sql` to get revenue by hotel `category` for
# MAGIC completed bookings. Then use a window function to rank the **top 3 hotels by
# MAGIC revenue within each city**.

# COMMAND ----------

# TODO: spark.sql(...) for revenue by category
bookings_df.createOrReplaceTempView("bookings")
hotels_df.createOrReplaceTempView("hotels")
# spark.sql("SELECT * FROM bookings limit 5").show()
category_revenue_df = spark.sql("""
    SELECT
        h.category,
        SUM(b.amount * b.nights) AS total_revenue
    FROM bookings b
    INNER JOIN hotels h
        ON b.hotel_id = h.hotel_id
    WHERE b.status = 'completed'
    GROUP BY h.category
    ORDER BY total_revenue DESC
""")

category_revenue_df.show()




# COMMAND ----------

# TODO: window function for top 3 hotels per city
ranked_hotels_df = spark.sql("""
    WITH hotel_revenue AS (
        SELECT
            h.city,
            h.hotel_id,
            h.hotel_name,
            SUM(b.amount * b.nights) AS total_revenue
        FROM bookings b
        INNER JOIN hotels h
            ON b.hotel_id = h.hotel_id
        WHERE b.status = 'completed'
        GROUP BY
            h.city,
            h.hotel_id,
            h.hotel_name
    ),

    ranked_hotels AS (
        SELECT
            *,
            ROW_NUMBER() OVER (
                PARTITION BY city
                ORDER BY total_revenue DESC
            ) AS revenue_rank
        FROM hotel_revenue
    )

    SELECT *
    FROM ranked_hotels
    WHERE revenue_rank <= 3
    ORDER BY city, revenue_rank
""")

ranked_hotels_df.show()


# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 7 - Write the result
# MAGIC Write your city-revenue result as **Parquet**, and also as a **Delta table** with
# MAGIC `saveAsTable`. Read the Delta table back to confirm.

# COMMAND ----------


ranked_hotels_df.write \
    .format("parquet") \
    .mode("overwrite") \
    .save("/Volumes/workspace/default/staynest/city_revenue_parquet")
# -- SHOW CATALOGS;
# -- SHOW SCHEMAS IN workspace;
# -- SHOW VOLUMES IN workspace.default

# parquet_df = spark.read \
#     .format("parquet") \
#     .load("/Volumes/workspace/default/staynest/city_revenue_parquet")

# parquet_df.show()


# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 8 - One chained pipeline
# MAGIC In a single chain: keep completed bookings, join hotels, keep hotels with
# MAGIC `star_rating >= 4.0`, group by `city`, sum revenue, order descending, take the
# MAGIC top 5. End with one `.show()`.

# COMMAND ----------

from pyspark.sql.functions import col, sum

b = bookings_df.alias("b")
h = hotels_df.alias("h")

result_df = (
    b
    .filter(col("b.status") == "completed")
    .join(h, col("b.hotel_id") == col("h.hotel_id"), "inner")
    .filter(col("h.star_rating") >= 4.0)
    .groupBy(col("h.city").alias("city"))
    .agg(
        sum(col("b.amount") * col("b.nights")).alias("total_revenue")
    )
    .orderBy(col("total_revenue").desc())
    .limit(5)
)

result_df.show()
