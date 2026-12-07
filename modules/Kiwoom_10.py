# -*- coding:utf-8 -*-
"""키움증권 — 서버 모듈. scrapers/kiwoom_core.py 사용."""
from modules._wrapper import run_sync_core
from scrapers.kiwoom_core import scrape_kiwoom


async def Kiwoom_checkNewArticle():
    return await run_sync_core("Kiwoom_10", "Kiwoom", scrape_kiwoom)
