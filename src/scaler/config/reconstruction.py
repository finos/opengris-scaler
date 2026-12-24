"""ConfigClass reconstruction helpers.

A ConfigClass is built from two data sources, which meet in _from_args():

  argparse   ->  _from_args(cls, kwargs)          (no subcommands)
               _from_args_with_subcommands(cls, kwargs, dest)   (with subcommands)
  TOML dict  ->  _from_section(cls, section, dict)   (flattens the dict, then calls _from_args)

Call-graph summary
------------------
ConfigClass.from_args()
  +- _from_args_with_subcommands()   # if class has subcommand fields
       +- _from_args_with_subcommands()   # recurse for nested subcommands
       +- _from_args()              # for non-subcommand fields at each level
  +- _from_args()                  # no subcommands - direct path
       +- _from_section()          # for every field that carries section= metadata
"""

import dataclasses
from typing import Any, Dict, Optional, Type, TypeVar, get_args, get_origin

from scaler.config.loading import (
    _raise_about_missing_fields,
    _raise_about_unknown_keys,
    _toml_section_defaults,
    _warn_about_unknown_keys,
)
from scaler.config.type_utils import (
    get_list_type,
    get_optional_type,
    get_type_args,
    get_union_args,
    is_config_class,
    is_list,
    is_optional,
    is_union,
)

T = TypeVar("T")


def _from_section(config_cls: Type[T], section: str, data: Dict[str, Any], *, strict: bool = False) -> T:
    """Build a ConfigClass instance from a raw TOML section dict.

    This is the TOML-only reconstruction path.  It is called by _from_args
    whenever a field carries ``section=`` metadata, meaning its value comes
    directly from a TOML section rather than from CLI args.

    Key behaviours
    --------------
    * Key normalisation: TOML keys may use hyphens (e.g. ``num-workers``);
      these are converted to underscores before matching against dataclass
      field names.

    * Long-name lookup: when a field has an explicit ``long`` name that
      differs from the field name (e.g. ``long="--logging-level"`` for a
      field named ``level``), only the normalised long name (``logging_level``)
      is accepted as a TOML key - not the field name.  This matches the
      behaviour of ``_toml_section_defaults`` so both entry points accept
      identical TOML keys.

    * Flat vs. nested layout: if a field's type is itself a ConfigClass, two
      TOML layouts are supported:
        - Nested (explicit sub-table): the value at ``data[field.name]`` is a
          dict, which is passed down recursively.
        - Flat: the field name is absent from ``data`` (or its value is not a
          dict), so the composed class pulls its own fields from the
          *same* ``data`` dict.  This lets multiple composed
          classes share a single flat TOML section.

    * ``strict=True`` rejects unknown keys and validates native TOML values without CLI coercion.
      It applies to nested tagged unions and typed dictionary entries, not worker manager lists.

    * By default, type coercion follows ``_from_args`` - the
      field's explicit ``type`` metadata (if any) is tried first, then the
      type derived from the field's Python type annotation.  This ensures
      e.g. enum fields with an explicit ``type`` constructor and
      ConfigType address fields work identically in both entry points.

    Note: this function reads ``data`` without mutating it.
    """
    if strict:
        if not isinstance(data, dict):
            raise ValueError(f"{section} must be a TOML table")
        _raise_about_unknown_keys(section, data, config_cls)
    else:
        _warn_about_unknown_keys(section, data, config_cls)

    values = _toml_section_defaults(data, config_cls)
    _reconstruct_values(config_cls, section, values)
    if not strict:
        return _from_args(config_cls, values)

    _raise_about_missing_fields(section, values, config_cls)
    try:
        return config_cls(**values)
    except (TypeError, ValueError) as error:
        raise ValueError(f"{section}: {error}") from error


def _reconstruct_values(config_cls: type, section: str, values: Dict[str, Any]) -> None:
    """Reconstruct typed tables after CLI selectors and TOML defaults meet."""
    for field in dataclasses.fields(config_cls):
        label = f"{section}.{field.name}"
        if "discriminator" in field.metadata and is_union(field.type):
            discriminator = field.metadata["discriminator"]
            selector = values.pop(f"{field.name}.{discriminator}", None)
            if selector is None and field.name not in values:
                continue
            value = values.get(field.name, {})
            if selector is not None and isinstance(value, dict):
                value = {**value, discriminator: selector}
            member, fields = _select_tagged_config(field.type, discriminator, label, value, field.default_factory)
            values[field.name] = _from_section(member, label, fields, strict=True)
            continue

        if field.name not in values:
            continue
        value = values[field.name]
        annotation = get_optional_type(field.type) if is_optional(field.type) else field.type
        if get_origin(annotation) is not dict:
            continue
        args = get_args(annotation)
        if len(args) != 2 or args[0] is not str or not is_config_class(args[1]):
            continue
        if not isinstance(value, dict):
            raise ValueError(f"{label} must be a TOML table")
        values[field.name] = {
            key: _from_section(args[1], f"{label}[{key!r}]", entry, strict=True) for key, entry in value.items()
        }


def _from_args(config_cls: Type[T], kwargs: Dict[str, Any], toml_data: Optional[Dict[str, Any]] = None) -> T:
    """Build a ConfigClass instance from a flat argparse-kwargs dict.

    This is the CLI reconstruction path, used for configs without subcommands
    (or for the non-subcommand fields within a subcommand wrapper - see
    _from_args_with_subcommands).

    ``kwargs`` is the mutable dict produced by ``vars(parser.parse_args())``.
    Fields are *popped* from it as they are consumed, so the caller (or a
    sibling recursive call) sees only the fields it owns.  This pop-based
    protocol is what allows a flat argparse namespace to be partitioned across
    a tree of nested ConfigClass objects.

    ``toml_data`` is the full top-level TOML dict (i.e. the entire parsed
    config file).  It is only needed when ``config_cls`` has fields that carry
    ``section=`` metadata, meaning those fields are populated from a named TOML
    section rather than from CLI args (e.g. ``[worker_manager]`` tables that
    can contain a variable number of entries).

    Field dispatch
    --------------
    For each field in config_cls the function picks one of three paths:

    1. ``section=`` metadata - value comes from TOML, not from argparse.
       The raw TOML section is located by name and reconstructed via
       _from_section().  Handles three TOML shapes:
         a. Discriminated union list: each item has a ``type`` key (or
            whatever ``discriminator`` names) that selects the concrete class.
         b. Single dict (``[section]`` table): reconstructed as a single
            instance, wrapped in a list if the field type is List[...].
         c. List of dicts (``[[section]]`` array-of-tables): each item
            reconstructed independently.

    2. Nested ConfigClass (no ``section=``) - recurse into _from_args(),
       sharing the same mutable ``kwargs`` dict so the nested class consumes
       its own entries.

    3. Plain field - pop the value from ``kwargs`` and use it directly.
    """
    result_kwargs: Dict[str, Any] = {}
    for field in dataclasses.fields(config_cls):  # type: ignore[arg-type]
        if "section" in field.metadata:
            # This field is populated from a named TOML section, not from CLI args.
            section_name = field.metadata["section"]
            raw = (toml_data or {}).get(section_name)

            # Unwrap List[X] or Optional[X] to get the inner ConfigClass type
            # that _from_section will be called with.
            inner_type: Any
            if is_list(field.type):
                inner_type = get_list_type(field.type)
            elif is_optional(field.type):
                inner_type = get_optional_type(field.type)
            else:
                inner_type = field.type

            if raw is None:
                # Section absent from TOML: use an empty list or the field default.
                if is_list(field.type):
                    result_kwargs[field.name] = []
                elif field.default_factory is not dataclasses.MISSING:
                    result_kwargs[field.name] = field.default_factory()
                else:
                    result_kwargs[field.name] = None
            elif is_list(field.type) and is_union(inner_type):
                items = raw if isinstance(raw, list) else [raw]
                result_kwargs[field.name] = []
                for item_i, item in enumerate(items):
                    # Items can share a type, so a warning names the item by its position.
                    label = f"{section_name} #{item_i + 1}"
                    member, fields = _select_tagged_config(inner_type, field.metadata["discriminator"], label, item)
                    result_kwargs[field.name].append(_from_section(member, label, fields))
            elif isinstance(raw, dict):
                # Single TOML table [section]: reconstruct one instance.
                # If the field expects a list, wrap the single instance.
                instance: Any = _from_section(inner_type, section_name, raw)  # pyrefly: ignore[bad-argument-type]
                result_kwargs[field.name] = [instance] if is_list(field.type) else instance
            else:  # list of dicts - TOML [[array of tables]]
                # pyrefly: ignore[bad-argument-type]
                result_kwargs[field.name] = [_from_section(inner_type, section_name, item) for item in raw]
        elif is_config_class(field.type):
            # Nested ConfigClass with no section= - recurse, sharing the same
            # mutable kwargs so the nested class pops its own fields out.
            result_kwargs[field.name] = _from_args(field.type, kwargs)  # type: ignore[arg-type]
        elif field.name in kwargs:
            value = kwargs.pop(field.name)
            # argparse applies type conversion for CLI values but not for defaults set via
            # set_defaults() (which is how TOML values are injected).  Apply the same
            # conversion here so that e.g. enum fields and ConfigType address fields work
            # correctly when their values come from a TOML file rather than the CLI.
            if isinstance(value, str):
                type_fn = field.metadata.get("type") or get_type_args(field.type).get("type")
                if type_fn and type_fn is not str:
                    value = type_fn(value)
            result_kwargs[field.name] = value
    return config_cls(**result_kwargs)


def _from_args_with_subcommands(cls: Type[T], kwargs: Dict[str, Any], dest: str) -> T:
    """Build a ConfigClass that has CLI subcommand fields from a flat argparse-kwargs dict.

    This is the entry point for configs that use the ``subcommand`` field
    metadata, which corresponds to argparse subparsers.  For example,
    ``ScalerWorkerManagerConfig`` has mutually exclusive subcommand fields
    (``native``, ``symphony``, ``aws_ecs``, ``aws_batch``), only
    one of which is populated depending on what the user typed on the CLI.

    ``dest`` is the argparse ``dest`` name for the subparser choice at the
    current level (e.g. ``"_sub"`` at the top level, ``"_sub_native"``
    one level deeper).  argparse stores the chosen subcommand name under this
    key in the parsed namespace.

    Base case
    ---------
    If ``cls`` has no subcommand fields it is a leaf config; delegate directly
    to _from_args() and return.

    Recursive case
    --------------
    1. Pop ``kwargs[dest]`` to find which subcommand was selected.
    2. Look up the matching field and unwrap Optional[X] if needed to get the
       concrete config class.
    3. Recurse into _from_args_with_subcommands() for the selected subcommand,
       using an extended dest key (``"{dest}_{subcommand}"``).  This handles
       configs with more than one level of nested subparsers.
    4. Build the wrapper instance: all subcommand fields default to None, then
       the selected one is set to the reconstructed sub-config.  Non-subcommand
       fields on the wrapper class are reconstructed via _from_args().

    As in _from_args(), ``kwargs`` is mutated throughout - each level pops the
    fields it owns, leaving the rest for sibling or parent calls.
    """
    subcommand_fields = [f for f in dataclasses.fields(cls) if "subcommand" in f.metadata]  # type: ignore[arg-type]

    # Base case: no subcommands at this level - plain CLI config.
    if not subcommand_fields:
        return _from_args(cls, kwargs)

    # Pop the argparse dest key to find which subcommand the user selected.
    subcommand = kwargs.pop(dest)
    sub_field = next(f for f in subcommand_fields if f.name == subcommand)
    config_cls = get_optional_type(sub_field.type) if is_optional(sub_field.type) else sub_field.type

    # Recurse: the selected subcommand config may itself have further subcommands.
    selected_config = _from_args_with_subcommands(config_cls, kwargs, f"{dest}_{subcommand}")  # type: ignore[arg-type]

    # All subcommand slots default to None; fill in only the selected one.
    wrapper_kwargs: Dict[str, Any] = {f.name: None for f in subcommand_fields}
    wrapper_kwargs[subcommand] = selected_config

    # Reconstruct any non-subcommand fields on the wrapper class itself.
    for field in dataclasses.fields(cls):  # type: ignore[arg-type]
        if "subcommand" in field.metadata:
            continue
        if is_config_class(field.type):
            wrapper_kwargs[field.name] = _from_args(field.type, kwargs)  # type: ignore[arg-type]
        elif field.name in kwargs:
            wrapper_kwargs[field.name] = kwargs.pop(field.name)

    return cls(**wrapper_kwargs)


def _select_tagged_config(
    union: Any, discriminator: str, label: str, data: Any, default_factory: Any = dataclasses.MISSING
) -> tuple[type, dict[str, Any]]:
    if not isinstance(data, dict):
        raise ValueError(f"{label} must be a TOML table")
    if discriminator not in data and default_factory is not dataclasses.MISSING:
        return type(default_factory()), data

    tag_map = {member._tag: member for member in get_union_args(union)}
    tag = data.get(discriminator)
    if not isinstance(tag, str) or tag not in tag_map:
        raise ValueError(f"{label}: {discriminator} must be one of {', '.join(tag_map)}, got {tag!r}")
    return tag_map[tag], {key: value for key, value in data.items() if key != discriminator}
