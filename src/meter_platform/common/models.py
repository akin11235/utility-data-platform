from dataclasses import dataclass
from pyspark.sql import Column

# DQRule dataclass, DQResult, shared types

@dataclass
class DQRule:
    """
    A named data quality rule consisting of a boolean Spark column expression.

    Attributes:
        name:      Identifier used in logging and failure tagging.
        condition: Spark Column expression that evaluates to True for passing rows.

    Example:
        DQRule("positive_consumption", F.col("consumption_value") >= 0)
    """
    name: str
    condition: Column # True = row passes, False = row fails

