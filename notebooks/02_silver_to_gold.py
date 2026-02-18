from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as _sum, max as _max, min as _min, count, current_timestamp
from delta import configure_spark_with_delta_pip

# Initialize Spark
builder = SparkSession.builder \
    .appName("MeterIngestion_SilverToGold") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.DeltaCatalog")

spark = configure_spark_with_delta_pip(builder).getOrCreate()

# ========================================
# 1. READ SILVER DATA
# ========================================
print("📂 Reading Silver layer...")

intervals_df = spark.read.format("delta").load("data/silver/intervals")
registers_df = spark.read.format("delta").load("data/silver/registers")
reconciliation_df = spark.read.format("delta").load("data/silver/reconciliation")

# ========================================
# 2. AGGREGATE DAILY USAGE PER METER
# ========================================
print("\n📊 Aggregating daily usage...")

daily_usage = reconciliation_df.select(
    col("meter_id"),
    col("date"),
    col("register_total_kwh").alias("daily_usage_kwh"),  # Use register as authoritative
    col("interval_total_kwh"),
    col("variance_pct")
).withColumn(
    "quality_flag",
    when(col("variance_pct") > 2.0, "MISMATCH").otherwise("OK")
)

# Add summary statistics
daily_summary = daily_usage.groupBy("date").agg(
    count("meter_id").alias("meter_count"),
    _sum("daily_usage_kwh").alias("total_daily_kwh"),
    _max("daily_usage_kwh").alias("max_meter_usage_kwh"),
    _min("daily_usage_kwh").alias("min_meter_usage_kwh")
)

# ========================================
# 3. WRITE TO GOLD
# ========================================
print("\n💾 Writing to Gold layer...")

daily_usage.withColumn("created_at", current_timestamp()) \
    .write \
    .format("delta") \
    .mode("overwrite") \
    .partitionBy("date") \
    .save("data/gold/daily_usage")

print("✅ Gold daily_usage written")

daily_summary.withColumn("created_at", current_timestamp()) \
    .write \
    .format("delta") \
    .mode("overwrite") \
    .save("data/gold/daily_summary")

print("✅ Gold daily_summary written")

print("\n" + "="*50)
print("🎉 Silver → Gold processing complete!")
print("="*50)

# ========================================
# 4. DISPLAY RESULTS
# ========================================
print("\n📋 Sample Gold Output:")
spark.read.format("delta").load("data/gold/daily_usage").show(10)

print("\n📊 Daily Summary:")
spark.read.format("delta").load("data/gold/daily_summary").orderBy("date").show()

spark.stop()