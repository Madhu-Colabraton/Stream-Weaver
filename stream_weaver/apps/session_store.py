"""Helpers for rebinding schema registry session stores at runtime."""

from __future__ import annotations

import warnings
from collections.abc import Callable, MutableMapping
from typing import Any

from .registry import SchemaRegistrySessionProtocol

SessionStoreBinder = Callable[[SchemaRegistrySessionProtocol], None]

_DEPRECATION_MESSAGE = (
    "Session store binders are deprecated; rely on the backend caches initialized "
    "by 'initialize_backend' instead."
)


def create_session_store_binder(
    module_globals: MutableMapping[str, Any],
    *,
    workflow_attr: str = "workflow",
    on_bind: SessionStoreBinder | None = None,
) -> SessionStoreBinder:
    """Create a deprecated session store binder for legacy modules."""

    warnings.warn(_DEPRECATION_MESSAGE, DeprecationWarning, stacklevel=2)

    def binder(store: SchemaRegistrySessionProtocol) -> None:
        module_globals["SESSION_STORE"] = store
        workflow = module_globals.get(workflow_attr)
        if workflow is None:
            raise AttributeError(
                f"Workflow '{workflow_attr}' is not defined for session store binding."
            )
        workflow.session_store = store
        if on_bind is not None:
            on_bind(store)

    binder.__name__ = "bind_session_store"
    binder.__doc__ = (
        "Rebind module-level references to the provided session store. "
        "Deprecated in favour of backend cache access."
    )

    return binder


def rebind_registered_session_stores(store: SchemaRegistrySessionProtocol) -> None:
    """Backward compatible no-op for deprecated session binder support."""

    warnings.warn(_DEPRECATION_MESSAGE, DeprecationWarning, stacklevel=2)
