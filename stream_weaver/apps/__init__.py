"""Lazy loading helpers for Stream-Weaver application blueprints."""

from __future__ import annotations

from importlib import import_module
from typing import Dict, Iterable, Iterator, Tuple


_BLUEPRINT_NAMES: Dict[str, str] = {
    "landing": "landing",
    "schema_studio": "schema_studio",
    "kafka_registry_schema_viewer": "kafka_registry_schema_viewer",
    "kafka_producer": "kafka_producer",
    "kafka_consumer": "kafka_consumer",
}

__all__ = [
    "BLUEPRINT_NAMES",
    "iter_blueprints",
    "load_blueprint",
]

# Backwards compatibility for callers expecting the exported mapping name.
BLUEPRINT_NAMES = _BLUEPRINT_NAMES


def load_blueprint(name: str):
    """Import and return the Flask blueprint registered under ``name``."""

    try:
        module_name = _BLUEPRINT_NAMES[name]
    except KeyError as exc:  # pragma: no cover - defensive
        raise AttributeError(name) from exc

    module = import_module(f"{__name__}.{module_name}")
    blueprint = getattr(module, module_name)

    # ``Flask.register_blueprint`` requires the blueprint object to expose a
    # ``register`` attribute. If the import succeeded but we retrieved something
    # unexpected, raise a helpful error so configuration issues are surfaced
    # early.
    if not hasattr(blueprint, "register"):
        raise AttributeError(
            f"Object '{module_name}' from '{module.__name__}' is not a Flask blueprint."
        )

    return blueprint


def iter_blueprints(names: Iterable[str] | None = None) -> Iterator[Tuple[str, object]]:
    """Yield ``(name, blueprint)`` pairs for the requested blueprints."""

    if names is None:
        names = _BLUEPRINT_NAMES.keys()

    for name in names:
        if name not in _BLUEPRINT_NAMES:
            continue
        yield name, load_blueprint(name)


class _BlueprintProxy:
    """Proxy object that resolves a blueprint on first attribute access."""

    __slots__ = ("_name",)

    def __init__(self, name: str) -> None:
        self._name = name

    def _resolve(self):
        blueprint = load_blueprint(self._name)
        globals()[self._name] = blueprint
        return blueprint

    def __getattr__(self, attr: str):  # pragma: no cover - simple delegation
        return getattr(self._resolve(), attr)

    def __repr__(self) -> str:  # pragma: no cover - debugging helper
        return f"<BlueprintProxy name={self._name!r}>"


for _name in _BLUEPRINT_NAMES:
    __all__.append(_name)
    globals().setdefault(_name, _BlueprintProxy(_name))


del _name
