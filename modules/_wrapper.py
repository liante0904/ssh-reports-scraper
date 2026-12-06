# -*- coding:utf-8 -*-
"""Shared async wrapper adapter for sync scrapers/*_core.py modules."""

from __future__ import annotations

import asyncio
from typing import Callable

from loguru import logger

from models.ConfigManager import config


async def run_sync_core(
    config_key: str,
    label: str,
    core_fn: Callable[[object], list[dict]],
    *,
    raise_on_error: bool = False,
) -> list[dict]:
    """Run a sync core scraper in the default executor with unified config/logging."""
    cfg = config.get_urls(config_key)
    if not cfg:
        logger.warning(f"No config for {config_key}")
        return []

    loop = asyncio.get_running_loop()
    try:
        result = await loop.run_in_executor(None, core_fn, cfg)
        logger.info(f"{label} Scraper: Found {len(result)} articles")
        return result
    except Exception as exc:
        logger.exception(f"{label} Scraper Error: {exc}")
        if raise_on_error:
            raise
        return []
