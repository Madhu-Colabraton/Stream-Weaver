"""Shared workflow core for Stream-Weaver applications."""

__all__ = [
    "SchemaWorkflow",
    "AvroContainerPreview",
    "MessagingDetection",
    "SchemaFetchResult",
    "SchemaSource",
    "WorkflowLoadResult",
    "WorkflowExportResult",
    "DeliveryResult",
    "WorkflowError",
    "FetchError",
    "FieldValidationError",
    "SchemaProcessingError",
    "DeliveryError",
]


def __getattr__(name):
    if name == "SchemaWorkflow":
        from .workflow import SchemaWorkflow as obj

        return obj

    if name in {
        "DeliveryError",
        "FetchError",
        "FieldValidationError",
        "SchemaProcessingError",
        "WorkflowError",
    }:
        from . import errors as module

        return getattr(module, name)

    if name in {
        "AvroContainerPreview",
        "DeliveryResult",
        "MessagingDetection",
        "SchemaFetchResult",
        "SchemaSource",
        "WorkflowExportResult",
        "WorkflowLoadResult",
    }:
        from . import types as module

        return getattr(module, name)

    raise AttributeError(name)
