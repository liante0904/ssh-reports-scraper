import importlib
import pytest


@pytest.mark.parametrize(
    "module_name",
    [
        "yaml",
        "holidays",
        "requests",
        "bs4",
    ],
)
def test_required_runtime_dependencies_importable(module_name):
    """Ensure critical runtime packages pinned after recent packaging fixes stay importable."""
    assert importlib.import_module(module_name) is not None
