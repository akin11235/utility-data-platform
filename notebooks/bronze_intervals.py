# Databricks notebook source
import sys
sys.path.insert(0, "/Workspace/Users/doladunmoye@yahoo.com/.bundle/meter-platform/dev/files/src")

from meter_platform.bronze.pipeline import run_bronze_pipeline
from meter_platform.common.spark_session import get_spark
from meter_platform.common.config_loader import load_config
import uuid

spark  = get_spark()
config = load_config("/Workspace/Users/doladunmoye@yahoo.com/.bundle/meter-platform/dev/files/configs/bronze.yaml")
run_id = str(uuid.uuid4())

run_bronze_pipeline(spark, config, run_id)