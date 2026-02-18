import sys
import os

# Adds the parent directory to the path
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, explode_outer, size, coalesce, when, 
    lit, abs as _abs, sum as _sum, max as _max, min as _min,
    to_timestamp, current_timestamp, expr
)
from delta import configure_spark_with_delta_pip
import sys
sys.path.append('..')
from config.schema import bronze_schema
from utils.dq_logger import DQLogger

# Initialize Spark with Delta Lake
builder = SparkSession.builder \
    .appName("MeterIngestion_BronzeToSilver") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.DeltaCatalog") \
    .config("spark.sql.shuffle.partitions", "8")

spark = configure_spark_with_delta_pip(builder).getOrCreate()

dq_logger = DQLogger()

# ========================================
# 1. READ BRONZE DATA
# ========================================
print("📂 Reading Bronze layer...")

bronze_df = spark.read \
    .schema(bronze_schema) \
    .option("mode", "PERMISSIVE") \
    .option("columnNameOfCorruptRecord", "_corrupt_record") \
    .json("data/bronze/meter_head_001/*.json")

print(f"✅ Loaded {bronze_df.count()} files from Bronze")

# Check for corrupt records
corrupt_count = bronze_df.filter(col("_corrupt_record").isNotNull()).count()
if corrupt_count > 0:
    print(f"🚨 Found {corrupt_count} corrupt JSON files!")
    bronze_df.filter(col("_corrupt_record").isNotNull()).show(truncate=False)
    dq_logger.log("SYSTEM", "MALFORMED_JSON", "CRITICAL", 
                  {"count": corrupt_count})

# Filter out corrupt records for processing
clean_df = bronze_df.filter(col("_corrupt_record").isNull())

# ========================================
# 2. DETECT MISSING FILES
# ========================================
print("\n🔍 Checking for missing dates...")

from datetime import datetime, timedelta

expected_dates = [
    (datetime(2025, 6, 1) + timedelta(days=i)).strftime("%Y%m%d")
    for i in range(30)  # June has 30 days
]

actual_dates = clean_df.select("date").distinct().rdd.flatMap(lambda x: x).collect()
missing_dates = set(expected_dates) - set(actual_dates)

if missing_dates:
    print(f"🚨 Missing dates: {sorted(missing_dates)}")
    for missing_date in missing_dates:
        dq_logger.log("meter_head_001", "MISSING_DAILY_FILE", "CRITICAL",
                      {"date": missing_date})
else:
    print("✅ All expected dates present")

# ========================================
# 3. EXPLODE INTERVAL RECORDS
# ========================================
print("\n📊 Processing interval records...")

intervals_df = clean_df.select(
    col("meter_id"),
    col("date"),
    explode_outer("interval_records").alias("interval")
).select(
    "meter_id",
    "date",
    col("interval.interval_end").alias("interval_end"),
    col("interval.value").alias("value"),
    col("interval.tou").alias("tou")
)

# ========================================
# 4. DATA QUALITY CHECKS - INTERVALS
# ========================================
print("\n🔬 Running DQ checks on intervals...")

# 4a. Validate interval count per meter per day
interval_counts = intervals_df.groupBy("meter_id", "date").count()
incomplete_intervals = interval_counts.filter(col("count") < 96)

if incomplete_intervals.count() > 0:
    print(f"⚠️  Found {incomplete_intervals.count()} days with incomplete intervals")
    incomplete_intervals.show()
    
    # Log each incomplete day
    for row in incomplete_intervals.collect():
        dq_logger.log(row.meter_id, "INCOMPLETE_INTERVAL_SET", "WARNING",
                      {"date": row.date, "count": row["count"], "expected": 96})

# 4b. Check for null values
null_values = intervals_df.filter(col("value").isNull())
null_count = null_values.count()

if null_count > 0:
    print(f"⚠️  Found {null_count} intervals with null values")
    for row in null_values.collect():
        dq_logger.log(row.meter_id, "NULL_INTERVAL_VALUE", "WARNING",
                      {"date": row.date, "interval_end": str(row.interval_end)})

# 4c. Check for negative values
negative_values = intervals_df.filter(col("value") < 0)
negative_count = negative_values.count()

if negative_count > 0:
    print(f"🚨 Found {negative_count} intervals with negative values!")
    negative_values.show()
    for row in negative_values.collect():
        dq_logger.log(row.meter_id, "NEGATIVE_INTERVAL_VALUE", "CRITICAL",
                      {"date": row.date, "value": float(row.value)})

# 4d. Normalize near-zero values
NEAR_ZERO_THRESHOLD = 0.01
intervals_df = intervals_df.withColumn(
    "value_normalized",
    when(col("value") < NEAR_ZERO_THRESHOLD, 0.0).otherwise(col("value"))
)

near_zero_count = intervals_df.filter(
    (col("value") < NEAR_ZERO_THRESHOLD) & (col("value") > 0)
).count()

if near_zero_count > 0:
    print(f"ℹ️  Normalized {near_zero_count} near-zero values to 0")

# 4e. Validate timestamps
intervals_df = intervals_df.withColumn(
    "is_valid_timestamp",
    (col("interval_end") > lit("2020-01-01").cast("timestamp")) &
    (col("interval_end") < current_timestamp() + expr("INTERVAL 1 HOUR"))
)

invalid_ts = intervals_df.filter(~col("is_valid_timestamp"))
invalid_ts_count = invalid_ts.count()

if invalid_ts_count > 0:
    print(f"🚨 Found {invalid_ts_count} invalid timestamps!")
    invalid_ts.show()
    for row in invalid_ts.collect():
        dq_logger.log(row.meter_id, "INVALID_TIMESTAMP", "CRITICAL",
                      {"interval_end": str(row.interval_end)})

# ========================================
# 5. PROCESS REGISTER RECORDS
# ========================================
print("\n📈 Processing register records...")

registers_df = clean_df.select(
    col("meter_id"),
    col("date"),
    explode_outer("register_records").alias("register")
).select(
    "meter_id",
    "date",
    col("register.timestamp").alias("timestamp"),
    col("register.reading").alias("reading"),
    col("register.tou").alias("tou")
)

# Calculate daily usage from registers
from pyspark.sql.window import Window

window_spec = Window.partitionBy("meter_id", "date").orderBy("timestamp")

registers_with_usage = registers_df.withColumn(
    "prev_reading",
    lag("reading").over(window_spec)
).withColumn(
    "daily_usage",
    col("reading") - col("prev_reading")
)

# Check for negative register deltas
negative_deltas = registers_with_usage.filter(col("daily_usage") < 0)
negative_delta_count = negative_deltas.count()

if negative_delta_count > 0:
    print(f"🚨 Found {negative_delta_count} negative register deltas!")
    negative_deltas.show()
    for row in negative_deltas.collect():
        dq_logger.log(row.meter_id, "NEGATIVE_REGISTER_DELTA", "CRITICAL",
                      {"date": row.date, "delta": float(row.daily_usage)})

# ========================================
# 6. RECONCILIATION: INTERVALS VS REGISTERS
# ========================================
print("\n🔄 Reconciling intervals vs registers...")

# Sum intervals per day (convert 15-min to hourly equivalent)
interval_daily_sum = intervals_df.groupBy("meter_id", "date").agg(
    (_sum("value_normalized") / 4).alias("interval_total_kwh")  # 15-min intervals
)

# Get register daily usage (last - first reading per day)
register_daily_usage = registers_df.groupBy("meter_id", "date").agg(
    (_max("reading") - _min("reading")).alias("register_total_kwh")
)

# Join and compare
reconciliation_df = interval_daily_sum.join(
    register_daily_usage,
    on=["meter_id", "date"],
    how="outer"
).withColumn(
    "variance",
    _abs(col("interval_total_kwh") - col("register_total_kwh"))
).withColumn(
    "variance_pct",
    (col("variance") / col("register_total_kwh")) * 100
)

# Flag mismatches > 2% tolerance
TOLERANCE_PCT = 2.0
mismatches = reconciliation_df.filter(col("variance_pct") > TOLERANCE_PCT)
mismatch_count = mismatches.count()

if mismatch_count > 0:
    print(f"⚠️  Found {mismatch_count} days with interval/register mismatch > {TOLERANCE_PCT}%")
    mismatches.show()
    for row in mismatches.collect():
        dq_logger.log(row.meter_id, "INTERVAL_REGISTER_MISMATCH", "WARNING",
                      {
                          "date": row.date,
                          "interval_total": float(row.interval_total_kwh),
                          "register_total": float(row.register_total_kwh),
                          "variance_pct": float(row.variance_pct)
                      })

# ========================================
# 7. WRITE TO SILVER (DELTA LAKE)
# ========================================
print("\n💾 Writing to Silver layer...")

# Add metadata columns
silver_intervals = intervals_df.withColumn(
    "processed_at",
    current_timestamp()
).withColumn(
    "source_layer",
    lit("bronze")
)

# Write intervals
silver_intervals.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .partitionBy("date") \
    .save("data/silver/intervals")

print("✅ Silver intervals written")

# Write registers
registers_with_usage.withColumn("processed_at", current_timestamp()) \
    .write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .partitionBy("date") \
    .save("data/silver/registers")

print("✅ Silver registers written")

# Write reconciliation results
reconciliation_df.withColumn("processed_at", current_timestamp()) \
    .write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .save("data/silver/reconciliation")

print("✅ Silver reconciliation written")

print("\n" + "="*50)
print("🎉 Bronze → Silver processing complete!")
print("="*50)

spark.stop()