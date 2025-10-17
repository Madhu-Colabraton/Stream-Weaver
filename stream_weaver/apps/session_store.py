"""Helpers for rebinding schema registry session stores at runtime."""

from __future__ import annotations

from collections.abc import Callable, MutableMapping
from typing import Any

from .registry import SchemaRegistrySessionProtocol

SessionStoreBinder = Callable[[SchemaRegistrySessionProtocol], None]

_BINDERS: list[SessionStoreBinder] = []


def register_session_store_binder(binder: SessionStoreBinder) -> SessionStoreBinder:
    """Register ``binder`` so the application factory can rebind it later."""

    if binder not in _BINDERS:
        _BINDERS.append(binder)
    return binder


def create_session_store_binder(
    module_globals: MutableMapping[str, Any],
    *,
    workflow_attr: str = "workflow",
    on_bind: SessionStoreBinder | None = None,
) -> SessionStoreBinder:
    """Create and register a standard session store binder for a module.

    Parameters
    ----------
    module_globals:
        The ``globals()`` mapping for the caller so the binder can update the
        module-level ``SESSION_STORE`` reference.
    workflow_attr:
        The global name of the workflow instance that should be rebound. The
        default assumes modules expose a ``workflow`` variable.
    on_bind:
        Optional callable invoked after the ``SESSION_STORE`` and workflow have
        been updated, allowing modules to perform additional bookkeeping.
    """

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
    binder.__doc__ = "Rebind module-level references to the provided session store."

    return register_session_store_binder(binder)


def rebind_registered_session_stores(store: SchemaRegistrySessionProtocol) -> None:
    """Invoke all registered binders with ``store``."""

    for binder in list(_BINDERS):
        binder(store)

