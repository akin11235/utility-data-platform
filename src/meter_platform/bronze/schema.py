from pyspark.sql.types import (
    StructType, StructField,
    StringType, ArrayType, DoubleType, MapType
)

interval_record = StructType([
    StructField("timestamp", StringType()),
    StructField("measurement", DoubleType()),
    StructField("uom", StringType()),
    StructField("attributes", MapType(StringType(), StringType()))
])

register_record = StructType([
    StructField("timestamp",   StringType()),
    StructField("measurement", DoubleType()),
    StructField("uom",         StringType()),
    StructField("attributes",  MapType(StringType(), StringType()))
])

meter_point = StructType([
    StructField("meter_id", StringType()),
    StructField("interval_records", ArrayType(interval_record)),
    StructField("register_records", ArrayType(register_record))
])

RAW_SCHEMA = StructType([
    StructField("utc_doy",      StringType()),
    StructField("utc_date",     StringType()),
    StructField("mdm_id",       StringType()),
    StructField("meter_points", ArrayType(meter_point))
])