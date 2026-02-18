from pyspark.sql import SparkSession
from meter_platform.bronze.schema import RAW_SCHEMA

class BronzeReader:

    def __init__(self, spark: SparkSession, config: dict):
        self.spark = spark
        self.config = config


    def read_batch(self):
        return(
            self.spark.read
            .option("multiLine", "true")
            .schema(RAW_SCHEMA)
            .json(self.config["raw_path"])
        )
    
    
    def read_stream(self):
        return (
            self.spark.readStream
            .schema(RAW_SCHEMA)
            .json(self.config["raw_path"])
        )
