from importlib.resources import files
from pathlib import Path

PRODUCT_NAME = "lakebridge"

# Resources are referenced in YAML via repo-relative paths like
# "src/databricks/labs/lakebridge/resources/...". The prefix below is prepended
# to those paths, so it must point at a directory that contains `src/...`.
# `databricks labs install` unpacks the repo into ~/.databricks/labs/lakebridge/lib/,
# but for `pip install -e .` the repo root itself is the correct prefix — fall
# back to locating it from the installed package's file path.
_SRC_MARKER = Path("src") / "databricks" / "labs" / PRODUCT_NAME


def _find_product_path_prefix() -> Path:
    candidates: list[Path] = [Path.home() / ".databricks" / "labs" / PRODUCT_NAME / "lib"]
    try:
        pkg_path = Path(str(files(f"databricks.labs.{PRODUCT_NAME}")))
        # Editable / source layout: <repo>/src/databricks/labs/lakebridge
        if len(pkg_path.parents) >= 4:
            candidates.append(pkg_path.parents[3])
    except (ModuleNotFoundError, TypeError, ValueError):
        pass
    for candidate in candidates:
        if (candidate / _SRC_MARKER).is_dir():
            return candidate
    return candidates[0]


PRODUCT_PATH_PREFIX = _find_product_path_prefix()

PLATFORM_TO_SOURCE_TECHNOLOGY_CFG = {
    "synapse": "src/databricks/labs/lakebridge/resources/assessments/synapse/pipeline_config.yml",
    "snowflake": "src/databricks/labs/lakebridge/resources/assessments/snowflake/pipeline_config.yml",
}

# TODO modify this PLATFORM_TO_SOURCE_TECHNOLOGY.keys() once all platforms are supported
PROFILER_SOURCE_SYSTEM = ["synapse", "snowflake"]


# This flag indicates whether a connector is required for the source system when pipeline is trigger
# For example in the case of synapse no connector is required and the python scripts
# manage the connection by directly reading the credentials files
# Revisit this when more source systems are added to standardize the approach
CONNECTOR_REQUIRED = {
    "synapse": False,
    "mssql": True,
    "snowflake": True,
}
