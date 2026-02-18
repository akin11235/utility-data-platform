from meter_platform.bronze.reader import BronzeReader
from meter_platform.bronze.writer import BronzeWriter
from meter_platform.bronze import transformations as T
from meter_platform.bronze.dq_rules import interval_rules, register_rules
from meter_platform.common.dq_runner import run_dq
from meter_platform.common.logger import get_logger

logger = get_logger(__name__)

def run_bronze_pipeline(spark, config: dict, run_id: str) -> None:
    logger.info(f"Starting bronze pipeline | run_id={run_id}")

    reader = BronzeReader(spark, config)
    writer = BronzeWriter(spark, config["catalog"])

    # 1 — ingest
    raw_df = reader.read_batch()
    logger.info("Raw data ingested")

    # 2 — flatten
    meters_df    = T.explode_meter_points(raw_df)
    intervals_df = T.explode_intervals(meters_df)
    registers_df = T.explode_registers(meters_df)

    # 3 — add metadata
    intervals_df = T.add_ingestion_metadata(intervals_df, run_id)
    registers_df = T.add_ingestion_metadata(registers_df, run_id)

    # 4 — dq
    intervals_df, intervals_failed = run_dq(intervals_df, interval_rules(config))
    registers_df, registers_failed = run_dq(registers_df, register_rules(config))

    # 5 — write
    writer.write_table(intervals_df,     "bronze", "intervals",        ["utc_date"])
    writer.write_table(registers_df,     "bronze", "registers",        ["utc_date"])
    writer.write_table(intervals_failed, "bronze", "intervals_failed", ["utc_date"])
    writer.write_table(registers_failed, "bronze", "registers_failed", ["utc_date"])

    logger.info("Bronze pipeline complete")