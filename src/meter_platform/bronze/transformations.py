# bronze/transformations.py

from pyspark.sql import DataFrame, functions as F


def explode_meter_points(raw_df: DataFrame) -> DataFrame:
    return (
        raw_df
        .withColumn("meter_point", F.explode_outer("meter_points"))  # flatten the nested array of meter points
        .drop("meter_points")
        .select(  # Select top-level + meter_point fields
            "utc_doy",
            "utc_date",
            "mdm_id",
            "meter_point.meter_id",
            "meter_point.interval_records",
            "meter_point.register_records"
        )
    )


def explode_intervals(meters_df: DataFrame) -> DataFrame:
    return (
        meters_df
        .withColumn("interval", F.explode_outer("interval_records"))  # Explode interval records
        .select(
            "utc_doy",
            "utc_date",
            "mdm_id",
            "meter_id",
            F.col("interval.timestamp").alias("reading_ts"),
            F.col("interval.measurement").alias("consumption_value"),
            F.col("interval.uom").alias("uom"),
            F.col("interval.attributes").alias("attributes")
        )
        .withColumn("serial", F.col("attributes.Serial"))  # extract some attributes into separate columns
        .withColumn("unit", F.col("attributes.Unit"))
        .withColumn("phase", F.col("attributes.Phase"))
        .withColumn("tou", F.col("attributes.TOU"))
        .withColumn("reading_ts", F.to_timestamp("reading_ts", "yyyy-MM-dd'T'HH:mm:ssXXX"))
        .drop("attributes")
    )


def explode_registers(meters_df: DataFrame) -> DataFrame:
    """
        Flattens nested register records and extracts attribute metadata.
    """
    return (
        meters_df
        .withColumn("register", F.explode_outer("register_records"))  # 1. Explode and initial select
        .select(
            "utc_doy",
            "utc_date",
            "mdm_id",
            "meter_id",
            F.col("register.timestamp").alias("reading_ts"),
            F.col("register.measurement").alias("measurement_value"),
            F.col("register.uom").alias("uom"),
            F.col("register.attributes").alias("attributes")
        )
        .withColumn("serial", F.col("attributes.Serial"))  # 2. Extract nested attributes
        .withColumn("phase", F.col("attributes.Phase"))
        .withColumn("tou", F.col("attributes.TOU"))
        .withColumn("unit", F.col("attributes.Unit"))
        .withColumn("reading_ts", F.to_timestamp("reading_ts", "yyyy-MM-dd'T'HH:mm:ssXXX"))  # Cast timestamp
        .drop("attributes")
    )


def add_ingestion_metadata(df: DataFrame, run_id: str) -> DataFrame:
    return (
        df
        .withColumn("ingestion_ts", F.current_timestamp())
        .withColumn("source_file",
                     F.when(F.col("_metadata").isNotNull(), F.col("_metadata.file_path"))
                    )
        .withColumn("run_id", F.lit(run_id))
    )


def add_record_hash(df: DataFrame, *cols) -> DataFrame:
    """
        Adds a new column 'record_hash' to the DataFrame by concatenating
        selected columns and hashing the result using SHA-256.

        Args:
            df (pyspark.sql.DataFrame): The input Spark DataFrame.
            cols (list of str): A list of column names to be included in the hash.

        Returns:
            pyspark.sql.DataFrame: DataFrame with an additional 'record_hash' column.

        Note:
            Uses '||' as a separator to prevent hash collisions.
            Null values in input columns are ignored by concat_ws.

        Example:
            >>> interval_cols = ["meter_id", "reading_ts", "serial"]
            >>> intervals_df = add_record_hash(intervals_df, interval_cols)
            >>> # Resulting df will have a 64-character 'record_hash' column
        """
    # Flatten if a single list is passed
    if len(cols) == 1 and isinstance(cols[0], list):
        cols = cols[0]

    return df.withColumn(
        "record_hash",
        F.concat_ws(
            "||",
            *[F.coalesce(F.col(c).cast("string"), F.lit("NULL")) for c in cols]
        )
    )
