from pyspark.sql import DataFrame, SparkSession


class BronzeWriter:

    def __init__(self, spark: SparkSession, config: dict):
        self.spark = spark

        env = config.get("env", "dev")
        catalogs = config.get("catalogs", {})
        if env not in catalogs:
            raise KeyError(f"No catalog found for environment '{env}' in config")

        self.catalog = catalogs[env]

    def write_table(
            self,
            df: DataFrame,
            schema_name: str,
            table_name: str,
            partition_cols: list[str] | None,
            mode: str = "append"
    ) -> None:
        """
        Writes a Spark DataFrame to a Delta table with optional partitioning.

        Args:
            df (DataFrame): Spark DataFrame to write
            schema_name (str): Database/schema name
            table_name (str): Table name
            *partition_col (str): Optional partition columns
            mode (str): Write mode: 'append' or 'overwrite'
        """

        partition_cols = partition_cols or []

        # 1. Create the Schema if it doesn't exist
        # Backtick-quote the catalog to handle names with hyphens or dots
        self.spark.sql(
            f"CREATE SCHEMA IF NOT EXISTS `{self.catalog}`.`{schema_name}`"
        )
    
        full_table_name = f"`{self.catalog}`.`{schema_name}`.`{table_name}`"

        
        try:
            table_exists = self.spark.catalog.tableExists(full_table_name)
            if not table_exists:
                print(f"Creating new table: {full_table_name}")

            (
                df.write
                .format("delta")
                .partitionBy(*partition_cols)
                .mode(mode)
                .option("mergeSchema", "true")
                .saveAsTable(full_table_name)
            )

            print(f"✅ Successfully wrote to {full_table_name} ({mode})")

        except Exception as e:
            print(f"❌ Error writing to {full_table_name}")
            raise
