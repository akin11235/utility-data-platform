# bronze/dq.py

from pyspark.sql import functions as F
from meter_platform.common.models import DQRule
# from meter_platform.common.config_loader import load_config

# config = load_config("configs/bronze.yaml")

# VALID_UOMS = ["kWh", "MJ", "MWh"]



def interval_rules(config: dict) -> list[DQRule]:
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