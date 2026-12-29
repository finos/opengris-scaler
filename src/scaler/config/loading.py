import dataclasses
import difflib
import json
import os
import sys
import tomllib
import typing
from typing import Any, Dict, Iterable, List, Optional, Tuple, Type

from scaler.config.mixins import ListConfigType
from scaler.config.type_utils import (
    get_optional_type,
    get_type_args,
    is_config_class,
    is_dict,
    is_list,
    is_list_config_type,
    is_optional,
    is_tuple,
)


def _find_config_arg(argv: List[str]) -> Optional[str]:
    """Pre-scan argv for --config/-c without invoking the full parser."""
    for i, arg in enumerate(argv):
        if arg in ("--config", "-c") and i + 1 < len(argv):
            return argv[i + 1]
        if arg.startswith("--config="):
            return arg.split("=", 1)[1]
    return None


def _load_toml(config_path: str, sections: Tuple[str, ...]) -> Dict[str, Any]:
    """Parse a TOML file, warn about each section that is not one of sections, and return its full contents."""
    with open(config_path, "rb") as f:
        toml_data = tomllib.load(f)

    for section in toml_data:
        if section not in sections:
            _print_warning(f"ignoring unknown config section [{section}]{_suggest(section, sections)}")

    return toml_data


def _warn_about_unknown_keys(section: str, section_data: Dict[str, Any], cls: type) -> None:
    """A misspelled key leaves the default of the right one in place, and nothing else would show it."""
    key_to_field, nested_classes = _get_toml_keys(cls)
    for key, value in section_data.items():
        name = key.replace("-", "_")
        if name in nested_classes and isinstance(value, dict):
            _warn_about_unknown_keys(f"{section}.{key}", value, nested_classes[name])
        elif name in nested_classes:
            _print_warning(f"ignoring config key {key} in [{section}], which must be a table")
        elif name not in key_to_field:
            _print_warning(f"ignoring unknown config key {key} in [{section}]{_suggest(name, key_to_field)}")


def _print_warning(message: str) -> None:
    print(f"warning: {message}", file=sys.stderr)  # the config that sets up logging is still being read


def _suggest(name: str, known_names: Iterable[str]) -> str:
    closest_names = difflib.get_close_matches(name, known_names, n=1)
    return f", did you mean {closest_names[0]}?" if closest_names else ""


def _get_toml_keys(cls: type) -> Tuple[Dict[str, dataclasses.Field[Any]], Dict[str, type]]:
    """Return the field of each TOML key of a section, and the config class of each table inside of it."""
    key_to_field: Dict[str, dataclasses.Field[Any]] = {}
    nested_classes: Dict[str, type] = {}
    for f in dataclasses.fields(cls):
        if is_config_class(f.type):
            nested_classes[f.name] = f.type  # type: ignore[assignment]
            for ff in dataclasses.fields(f.type):  # type: ignore[arg-type]
                long = ff.metadata.get("long", f"--{ff.name.replace('_', '-')}")
                key_to_field[long.lstrip("-").replace("-", "_")] = ff
        elif "subcommand" not in f.metadata and "section" not in f.metadata:
            long = f.metadata.get("long", f"--{f.name.replace('_', '-')}")
            key_to_field[long.lstrip("-").replace("-", "_")] = f

    return key_to_field, nested_classes


def _parse_list_config_type(key: str, values: List[Any], ty: Type[ListConfigType]) -> ListConfigType:
    try:
        return ty.from_list(values)
    except (TypeError, ValueError) as e:
        raise ValueError(f"{key}: {e}") from e


def _parse_toml_value(key: str, value: Any, ty: Any) -> Any:
    """Check that a list or a table is native TOML, argparse would parse a comma-separated string without an error."""
    if is_optional(ty):
        ty = get_optional_type(ty)

    if is_dict(ty):
        if not isinstance(value, dict) or not all(isinstance(item, str) for item in value.values()):
            raise ValueError(f'{key} must be a table of strings, such as {{ key = "value" }}, got {value!r}')
        return value

    if is_list(ty) or is_tuple(ty) or is_list_config_type(ty):
        if not isinstance(value, list):
            items = [item.strip() for item in str(value).split(",") if item.strip()]
            raise ValueError(f"{key} must be a list, such as {json.dumps(items)}, got {value!r}")
        if is_list_config_type(ty):
            return _parse_list_config_type(key, value, ty)
        if typing.get_args(ty)[:1] == (str,) and not all(isinstance(item, str) for item in value):
            raise ValueError(f"{key} must be a list of strings, got {value!r}")
        return value

    if isinstance(value, (list, dict)):
        raise ValueError(f"{key} must be a single value, got {value!r}")
    return value


def _toml_section_defaults(section_data: Dict[str, Any], cls: type) -> Dict[str, Any]:
    """Flatten a raw TOML section dict into argparse-compatible defaults.

    Keys correspond to the long CLI argument name (without '--'), and may use
    underscores or hyphens interchangeably. For fields without an explicit long
    name, the field name is used (which equals the auto-derived long name).
    Only returns keys that correspond to actual fields on cls (and its nested
    ConfigClass fields).

    The keys of a nested ConfigClass field are in the section itself, or in a table with the name of the field.
    For example, the table [scheduler.logging_config] holds the keys of the scheduler's logging_config field.
    """
    key_to_field, nested_classes = _get_toml_keys(cls)

    result: Dict[str, Any] = {}
    for key, value in section_data.items():
        name = key.replace("-", "_")
        if name in key_to_field:
            field = key_to_field[name]
            result[field.name] = _parse_toml_value(key, value, field.type)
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
