# -*- coding:utf-8 -*-
"""한양증권 — 서버 모듈. scrapers/hanyang_core.py 사용."""
from modules._wrapper import run_sync_core
from scrapers.hanyang_core import scrape_hanyang


async def Hanyang_checkNewArticle():
    return await run_sync_core("Hygood_22", "Hanyang", scrape_hanyang)
