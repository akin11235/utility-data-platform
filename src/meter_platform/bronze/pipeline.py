from meter_platform.bronze.reader import BronzeReader
from meter_platform.bronze.writer import BronzeWriter
from meter_platform.bronze import transformations as T
from meter_platform.bronze.dq_rules import interval_rules, register_rules
from meter_platform.common.dq_runner import run_dq
from meter_platform.common.logger import get_logger

logger = get_logger(__name__)


# def _resolve_config(config: dict) -> dict:
#     """
#     Resolve dynamic values that depend on the active environment.
#     Returns a shallow copy of config with 'catalog' and 'raw_path' injected.
#     """
#     env = config.get("env", "dev")
#     catalogs = config.get("catalogs", {})

#     if env not in catalogs:
#         raise KeyError(f"No catalog found for environment '{env}' in config")

#     catalog = catalogs[env]
#     raw_path = (
#         f"/Volumes/{catalog}"
#         f"/{config['raw_schema']}"
#         f"/{config['volume']}"
#     )

#     return {**config, "catalog": catalog, "raw_path": raw_path}


def run_bronze_pipeline(spark, config: dict, run_id: str) -> None:
    if not run_id:
        raise ValueError("run_id must be a non-empty string")

    logger.info(f"Starting bronze pipeline | run_id={run_id}")

    # Resolve env-dependent values once, up front
    # config = _resolve_config(config)

    # ----------------------------
    # Instantiate reader and writer
    # ----------------------------
    reader = BronzeReader(spark, config)
    writer = BronzeWriter(spark, config)

    # 1 — ingest
    raw_df = reader.read_batch()
    logger.info("Raw data ingested")

    # 2 — flatten
    meters_df    = T.explode_meter_points(raw_df)
    intervals_df = T.explode_intervals(meters_df)
    registers_df = T.explode_registers(meters_df)
    # Note: meters_df is intentionally not written to bronze;
    # it exists only as an intermediate to share the explode_meter_points result.

    # 3 — add metadata
    intervals_df = T.add_ingestion_metadata(intervals_df, run_id)
    registers_df = T.add_ingestion_metadata(registers_df, run_id)

    # 4 — dq
    intervals_df, intervals_failed = run_dq(intervals_df, interval_rules(config))
    registers_df, registers_failed = run_dq(registers_df, register_rules(config))

    logger.info(
        f"DQ complete | "
        f"intervals ok={intervals_df.count()} failed={intervals_failed.count()} | "
        f"registers ok={registers_df.count()} failed={registers_failed.count()}"
    )

    # 5 — write (valid records first, quarantine tables after)
    outputs = [
        ("intervals",        intervals_df),
        ("registers",        registers_df),
        ("intervals_failed", intervals_failed),
        ("registers_failed", registers_failed),
    ]

    for key, df in outputs:
        tbl = config["tables"][key]
        writer.write_table(df, tbl["schema_name"], tbl["table_name"], tbl["partition_cols"])

    logger.info("Bronze pipeline complete")