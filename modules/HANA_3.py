"""하나증권 — 서버 모듈. scrapers/hana_core.py 사용."""
from modules._wrapper import run_sync_core
from scrapers.hana_core import scrape_hana


async def HANA_checkNewArticle(full_fetch=False):
    return await run_sync_core("HANA_3", "HANA", scrape_hana)
