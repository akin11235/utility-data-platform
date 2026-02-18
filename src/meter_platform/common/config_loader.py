import yaml
from pathlib import Path
from meter_platform.common.exceptions import ConfigLoadError


def load_config(path: str) -> dict:
    config_path = Path(path)

    if not config_path.exists():
        raise ConfigLoadError(f"Config file not found: {path}")

    with open(config_path, "r") as f:
        config = yaml.safe_load(f)

    if config is None:
        raise ConfigLoadError(f"Config file is empty: {path}")

    return config