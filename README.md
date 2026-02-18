📁 Project Structure
```
meter-ingestion-local/
├── data/
│   ├── bronze/                    # Your 29 JSON files (simulates ADLS)
│   │   └── meter_head_001/
│   │       ├── B-2224220025_20250601.json
│   │       ├── B-2224220025_20250602.json
│   │       ├── ...
│   │       └── B-2224220025_20250630.json  # Missing 20250607
│   ├── silver/                    # Delta tables (processed data)
│   └── gold/                      # Delta tables (aggregates)
├── notebooks/
│   ├── 01_bronze_to_silver.py    # Parsing & DQ logic
│   ├── 02_silver_to_gold.py      # Aggregation
│   └── 03_dq_analysis.py         # Data quality dashboard
├── config/
│   └── schema.py                  # JSON schema definitions
├── utils/
│   ├── dq_logger.py              # DQ classification logic
│   └── parsers.py                # Parsing helpers
└── README.md
```

```
meter-data-platform/
│
├── src/
│   └── meter_platform/
│       │
│       ├── common/
│       │   ├── __init__.py
│       │   ├── logger.py
│       │   ├── config_loader.py
│       │   ├── spark_session.py
│       │   ├── exceptions.py        # DQRuleEvaluationError, SchemaValidationError, etc.
│       │   ├── models.py            # DQRule dataclass, DQResult, shared types
│       │   ├── dq_runner.py         # Moved here — logic is identical across layers
│       │   └── utils.py             # Keep small, strict about what goes here
│       │
│       ├── bronze/
│       │   ├── __init__.py
│       │   ├── pipeline.py
│       │   ├── reader.py
│       │   ├── transformations.py
│       │   ├── dq_rules.py          # Bronze-specific rules only
│       │   ├── writer.py
│       │   └── schema.py
│       │
│       ├── silver/
│       │   ├── __init__.py
│       │   ├── pipeline.py
│       │   ├── transformations.py
│       │   ├── dq_rules.py          # Silver-specific rules only
│       │   ├── writer.py
│       │   └── schema.py
│       │
│       └── gold/
│           ├── __init__.py
│           ├── pipeline.py
│           ├── transformations.py
│           ├── dq_rules.py
│           ├── writer.py
│           └── schema.py
│
├── tests/
│   ├── conftest.py                  # Shared Spark session, sample DataFrames
│   │
│   ├── unit/
│   │   ├── test_bronze_transforms.py
│   │   ├── test_bronze_dq_rules.py
│   │   ├── test_silver_transforms.py
│   │   ├── test_dq_runner.py        # Test runner logic once, not per layer
│   │   └── test_writer.py
│   │
│   └── integration/
│       ├── test_bronze_pipeline.py
│       └── test_silver_pipeline.py
│
├── configs/
│   ├── dev.yaml
│   ├── prod.yaml
│   ├── bronze.yaml
│   ├── silver.yaml
│   └── gold.yaml
│
├── jobs/
│   ├── bronze_intervals_job.py
│   ├── bronze_registers_job.py
│   └── silver_intervals_job.py
│
├── pyproject.toml
└── README.md
```

Better approach — keep your code on Windows, venv in WSL2's filesystem:
venv for wsl
# Navigate to your project on Windows filesystem
cd /mnt/c/dev/data-engineering/meter-ingestion-local

# Create the venv in WSL2's native filesystem instead
python3 -m venv ~/.venvs/meter-platform

# Activate it
source ~/.venvs/meter-platform/bin/activate

# Install from your project (pyproject.toml is still on Windows filesystem, that's fine)
pip install -e ".[dev]"

Then to activate it in future sessions:
source ~/.venvs/meter-platform/bin/activate
cd /mnt/c/dev/data-engineering/meter-ingestion-local
python jobs/bronze_intervals_job.py