"""Custom exceptions for the shared workflow."""

from __future__ import annotations


class WorkflowError(Exception):
    """Base class for workflow related errors."""


class FetchError(WorkflowError):
    """Raised when schema fetching fails."""


class SchemaProcessingError(WorkflowError):
    """Raised when schema parsing or normalization fails."""


class FieldValidationError(WorkflowError):
    """Raised when export data fails validation."""


class DeliveryError(WorkflowError):
    """Raised when delivering/exporting the validated payload fails."""

    def __init__(self, message: str, *, headers: dict | None = None):
        super().__init__(message)
        self.headers = headers or {}
