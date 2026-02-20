# bronze/dq.py

from pyspark.sql import functions as F
from meter_platform.common.models import DQRule

def interval_rules(config: dict) -> list[DQRule]:
    """
    Returns the DQ rules applied to the intervals DataFrame.

    Rows failing any rule are routed to the intervals_failed quarantine table.

    Rules:
        - not_null_meter_id:    meter_id must be present
        - not_null_reading_ts:  reading timestamp must be present
        - not_null_consumption: consumption_value must be present
        - positive_consumption: consumption_value must be >= 0
        - valid_uom:            uom must be one of config["dq"]["valid_uoms"]

    Args:
        config: Resolved pipeline config. Must contain config["dq"]["valid_uoms"].

    Returns:
        List of DQRule objects to be passed to run_dq().
    """
    valid_uoms = config["dq"]["valid_uoms"]
    return [
        DQRule("not_null_meter_id",     F.col("meter_id").isNotNull()),
        DQRule("not_null_reading_ts",   F.col("reading_ts").isNotNull()),
        DQRule("not_null_consumption",  F.col("consumption_value").isNotNull()),
        DQRule("positive_consumption",  F.col("consumption_value") >= 0),
        DQRule("valid_uom",             F.col("uom").isin(valid_uoms))
    ]


def register_rules(config: dict) -> list[DQRule]:
    valid_uoms = config["dq"]["valid_uoms"]
    return [
        DQRule("not_null_meter_id",       F.col("meter_id").isNotNull()),
        DQRule("not_null_reading_ts",     F.col("reading_ts").isNotNull()),
        DQRule("not_null_measurement",    F.col("measurement_value").isNotNull()),
        DQRule("valid_uom",               F.col("uom").isin(valid_uoms)),
    ]