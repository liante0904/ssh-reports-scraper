"""교보증권 — 서버 모듈. scrapers/kyobo_core.py 사용."""
from modules._wrapper import run_sync_core
from scrapers.kyobo_core import scrape_kyobo


async def Kyobo_checkNewArticle(full_fetch=False):
    return await run_sync_core("Kyobo_24", "Kyobo", scrape_kyobo)
