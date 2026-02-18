from dataclasses import dataclass
from pyspark.sql import Column

# DQRule dataclass, DQResult, shared types

@dataclass
class DQRule:
    name: str
    condition: Column # True = row passes, False = row fails

