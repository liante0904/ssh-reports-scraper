"""다올투자증권 — 서버 모듈. scrapers/daol_core.py 사용."""
from modules._wrapper import run_sync_core
from scrapers.daol_core import scrape_daol


async def DAOL_checkNewArticle():
    return await run_sync_core("DAOL_14", "DAOL", scrape_daol)
