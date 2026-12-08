"""Compatibility rules between a saved v1 JSON Schema and the current model."""


def breaking_changes(saved: dict, current: dict, path: str = "$") -> list[str]:
    """Changes after which an old consumer or an old queued message would fail."""
    problems = []
    saved_props, current_props = saved.get("properties", {}), current.get("properties", {})
    for name, old in saved_props.items():
        if name not in current_props:
            problems.append(f"{path}.{name}: field removed")
        else:
            problems += breaking_changes(old, current_props[name], f"{path}.{name}")
    old_required, new_required = set(saved.get("required", [])), set(current.get("required", []))
    problems += [f"{path}.{name}: no longer always sent" for name in old_required - new_required]
    problems += [f"{path}.{name}: new required field" for name in new_required - old_required]
    for key in ("type", "format", "const", "$ref", "minimum", "maximum", "exclusiveMinimum",
                "maximum", "minLength", "maxLength", "minItems", "maxItems"):
        if saved.get(key) != current.get(key):
            problems.append(f"{path}: {key} changed from {saved.get(key)!r} to {current.get(key)!r}")
    if saved.get("enum") != current.get("enum"):
        problems.append(f"{path}: allowed values changed")
    if "items" in saved:
        problems += breaking_changes(saved["items"], current.get("items", {}), f"{path}[]")
    for name, old in saved.get("$defs", {}).items():
        problems += breaking_changes(old, current.get("$defs", {}).get(name, {}), f"{path}#{name}")
    return problems
