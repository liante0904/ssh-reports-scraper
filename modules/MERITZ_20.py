"""메리츠증권 — 서버 모듈. scrapers/meritz_core.py 사용."""
from modules._wrapper import run_sync_core
from scrapers.meritz_core import scrape_meritz


async def MERITZ_checkNewArticle(full_fetch=False):
    return await run_sync_core("MERITZ_20", "MERITZ", scrape_meritz)
