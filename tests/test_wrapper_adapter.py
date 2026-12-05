import asyncio
import pytest

from modules import _wrapper


def test_run_sync_core_returns_empty_when_config_missing(monkeypatch):
    monkeypatch.setattr(_wrapper.config, "get_urls", lambda key: None)
    called = []
    result = asyncio.run(_wrapper.run_sync_core("MISSING", "Test", lambda cfg: called.append(cfg) or []))
    assert result == []
    assert called == []


def test_run_sync_core_delegates_to_core_fn(monkeypatch):
    monkeypatch.setattr(_wrapper.config, "get_urls", lambda key: {"url": "https://example.test"})
    result = asyncio.run(_wrapper.run_sync_core("DEMO", "Test", lambda cfg: [{"url": cfg["url"]}]))
    assert result == [{"url": "https://example.test"}]


def test_run_sync_core_handles_error_with_default_and_raise(monkeypatch):
    monkeypatch.setattr(_wrapper.config, "get_urls", lambda key: {"url": "https://example.test"})

    def boom(_cfg):
        raise RuntimeError("boom")

    assert asyncio.run(_wrapper.run_sync_core("DEMO", "Test", boom)) == []
    with pytest.raises(RuntimeError, match="boom"):
        asyncio.run(_wrapper.run_sync_core("DEMO", "Test", boom, raise_on_error=True))
