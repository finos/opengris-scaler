import dataclasses
import difflib
import os
import sys
import tomllib
from typing import Any, Dict, Iterable, List, Optional, Tuple

from scaler.config.type_utils import get_type_args, is_config_class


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
    for label, problem, hint in _toml_key_errors(section, section_data, cls):
        _print_warning(f"ignoring {problem} in [{label}]{hint}")


def _raise_about_unknown_keys(section: str, section_data: Dict[str, Any], cls: type) -> None:
    for label, problem, hint in _toml_key_errors(section, section_data, cls):
        raise ValueError(f"{label}: {problem}{hint}")


def _raise_about_missing_fields(section: str, values: Dict[str, Any], cls: type) -> None:
    for field in dataclasses.fields(cls):
        if not field.init or field.name in values:
            continue
        if field.default is dataclasses.MISSING and field.default_factory is dataclasses.MISSING:
            tag = getattr(cls, "_tag", section)
            raise ValueError(f"{tag} requires {section}.{field.name} in TOML")


def _toml_key_errors(section: str, section_data: Dict[str, Any], cls: type) -> Iterable[Tuple[str, str, str]]:
    key_to_dest, nested_classes = _get_toml_keys(cls)
    for key, value in section_data.items():
        name = key.replace("-", "_")
        if name in nested_classes and isinstance(value, dict):
            yield from _toml_key_errors(f"{section}.{key}", value, nested_classes[name])
        elif name in nested_classes:
            yield section, f"config key {key}", ", which must be a table"
        elif name not in key_to_dest:
            yield section, f"unknown config key {key}", _suggest(name, key_to_dest)


def _print_warning(message: str) -> None:
    print(f"warning: {message}", file=sys.stderr)  # the config that sets up logging is still being read


def _suggest(name: str, known_names: Iterable[str]) -> str:
    closest_names = difflib.get_close_matches(name, known_names, n=1)
    return f", did you mean {closest_names[0]}?" if closest_names else ""


def _get_toml_keys(cls: type) -> Tuple[Dict[str, str], Dict[str, type]]:
    """Return the argparse dest of each TOML key of a section, and the config class of each table inside of it."""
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

    return key_to_dest, nested_classes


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
    key_to_dest, nested_classes = _get_toml_keys(cls)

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
