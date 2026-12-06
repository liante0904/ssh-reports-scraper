# -*- coding:utf-8 -*-
"""한화투자증권 — 서버 모듈. scrapers/hanwha_core.py 사용."""
from modules._wrapper import run_sync_core
from scrapers.hanwha_core import scrape_hanwha


async def Hanwha_checkNewArticle():
    return await run_sync_core("Hanwhawm_21", "Hanwha", scrape_hanwha)
