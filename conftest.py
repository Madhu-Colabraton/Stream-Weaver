import warnings

try:
    import pytest_cov.plugin  # type: ignore  # noqa: F401
except ModuleNotFoundError:
    import pytest

    # type: ignore[name-defined]
    def pytest_addoption(parser: pytest.Parser) -> None:
        """Register no-op coverage options when pytest-cov is unavailable."""
        group = parser.getgroup("cov", "coverage reporting")
        group.addoption(
            "--cov",
            action="append",
            nargs="?",
            const="",
            default=[],
            help="No-op coverage option when pytest-cov is not installed.",
        )
        group.addoption(
            "--cov-report",
            action="append",
            default=[],
            help="No-op coverage option when pytest-cov is not installed.",
        )
        group.addoption(
            "--cov-fail-under",
            action="store",
            default=None,
            help="No-op coverage option when pytest-cov is not installed.",
        )

    # type: ignore[name-defined]
    def pytest_configure(config: pytest.Config) -> None:
        warnings.warn(
            "pytest-cov is not installed; coverage options will be ignored.",
            RuntimeWarning,
            stacklevel=2,
        )
