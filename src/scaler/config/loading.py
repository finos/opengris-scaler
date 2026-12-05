import dataclasses
import os
import tomllib
from typing import Any, Dict, List, Optional

from scaler.config.type_utils import get_type_args, is_config_class


def _find_config_arg(argv: List[str]) -> Optional[str]:
    """Pre-scan argv for --config/-c without invoking the full parser."""
    for i, arg in enumerate(argv):
        if arg in ("--config", "-c") and i + 1 < len(argv):
            return argv[i + 1]
        if arg.startswith("--config="):
            return arg.split("=", 1)[1]
    return None


def _load_toml(config_path: str) -> Dict[str, Any]:
    """Parse a TOML file and return its full contents as a dict."""
    with open(config_path, "rb") as f:
        return tomllib.load(f)


def _toml_section_defaults(section_data: Dict[str, Any], cls: type) -> Dict[str, Any]:
    """Flatten a raw TOML section dict into argparse-compatible defaults.

    Keys correspond to the long CLI argument name (without '--'), and may use
    underscores or hyphens interchangeably. For fields without an explicit long
    name, the field name is used (which equals the auto-derived long name).
    Only returns keys that correspond to actual fields on cls (and its nested
    ConfigClass fields), so unrelated TOML keys are silently ignored.

    The keys of a nested ConfigClass field are in the section itself, or in a table with the name of the field.
    For example, the table [scheduler.logging_config] holds the keys of the scheduler's logging_config field.
    """
    # Map normalized TOML key -> argparse dest (field name).
    key_to_dest: Dict[str, str] = {}
    nested_classes: Dict[str, type] = {}
    for f in dataclasses.fields(cls):
        if is_config_class(f.type):
            nested_classes[f.name] = f.type  # type: ignore[assignment]
            for ff in dataclasses.fields(f.type):  # type: ignore[arg-type]
                long = ff.metadata.get("long", f"--{ff.name.replace('_', '-')}")
                key_to_dest[long.lstrip("-").replace("-", "_")] = ff.name
        elif "subcommand" not in f.metadata and "section" not in f.metadata:
            long = f.metadata.get("long", f"--{f.name.replace('_', '-')}")
            key_to_dest[long.lstrip("-").replace("-", "_")] = f.name

    result: Dict[str, Any] = {}
    for key, value in section_data.items():
        name = key.replace("-", "_")
        if name in key_to_dest:
            result[key_to_dest[name]] = value
        elif name in nested_classes and isinstance(value, dict):
            result.update(_toml_section_defaults(value, nested_classes[name]))
    return result


def _env_defaults(cls: type) -> Dict[str, Any]:
    """Collect env-var values for fields that declare env_var= metadata.

    Applies the same type coercion that argparse would use for CLI values,
    so the value stored as a default is already the correct Python type.
    """
    result: Dict[str, Any] = {}
    for field in dataclasses.fields(cls):
        if is_config_class(field.type):
            result.update(_env_defaults(field.type))  # type: ignore[arg-type]
            continue
        env_name = field.metadata.get("env_var")
        if env_name and env_name in os.environ:
            raw = os.environ[env_name]
            type_func = field.metadata.get("type") or get_type_args(field.type).get("type")
            result[field.name] = type_func(raw) if type_func else raw
    return result
