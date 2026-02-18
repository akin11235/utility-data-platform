from pyspark.sql import DataFrame, SparkSession


class BronzeWriter:

    def __init__(self, spark: SparkSession, catalog: str):
        self.spark = spark
        self.catalog = catalog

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

        # 1. Create the Schema if it doesn't exist
        # We use backticks to handle catalog/schema names with hyphens or special characters
        self.spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{self.catalog}`.{schema_name}")
    
        full_table_name = f"`{self.catalog}`.{schema_name}.{table_name}"

        partition_cols = partition_cols or []
        
        try:
            # 2. Check for table existence for logging purposes
            table_exists = self.spark.catalog.tableExists(full_table_name)
            
            if not table_exists:
                print(f"Creating new table: {full_table_name}")
            
            # 3. Perform the Write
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
            raise e
