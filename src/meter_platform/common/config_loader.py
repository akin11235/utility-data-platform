import yaml
from pathlib import Path
from meter_platform.common.exceptions import ConfigLoadError


# def load_config(path: str) -> dict:
#     config_path = Path(path)

#     if not config_path.exists():
#         raise ConfigLoadError(f"Config file not found: {path}")

#     with open(config_path, "r") as f:
#         config = yaml.safe_load(f)

#     if config is None:
#         raise ConfigLoadError(f"Config file is empty: {path}")

#     return config


def load_config(path: str, env: str | None = None) -> dict:
    config_path = Path(path)
    if not config_path.exists():
        raise ConfigLoadError(f"Config file not found: {path}")
    with open(config_path, "r") as f:
        config = yaml.safe_load(f)
    if config is None:
        raise ConfigLoadError(f"Config file is empty: {path}")

    # Allow caller to override env (e.g. from a widget or CLI arg)
    if env:
        config["env"] = env

    # Resolve dynamic values before returning
    env = config.get("env", "dev")
    catalogs = config.get("catalogs", {})
    if env not in catalogs:
        raise ConfigLoadError(f"No catalog found for environment '{env}' in config")

    catalog = catalogs[env]
    config["catalog"] = catalog
    config["raw_path"] = f"/Volumes/{catalog}/{config['raw_schema']}/{config['volume']}"

    return config