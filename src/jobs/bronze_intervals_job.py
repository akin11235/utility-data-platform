# jobs/bronze_intervals_job.py
from meter_platform.common.spark_session import get_spark
from meter_platform.common.config_loader import load_config
from meter_platform.common.exceptions import MeterPlatformError
from meter_platform.common.logger import get_logger
from meter_platform.bronze.pipeline import run_bronze_pipeline
import uuid

logger = get_logger(__name__)

def main():
    try:
        spark  = get_spark()
        config = load_config("configs/bronze.yaml")
        run_id = str(uuid.uuid4())
        run_bronze_pipeline(spark, config, run_id)
    except MeterPlatformError as e:
        logger.error(f"Pipeline failed: {e}")
        raise

if __name__ == "__main__":
    main()