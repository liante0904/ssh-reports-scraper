import sys
"""Leading Securities — /news/insight 기반 HTML 파싱."""
import re
from datetime import datetime, timezone, timedelta
from urllib.parse import urljoin

import requests
from bs4 import BeautifulSoup

DEFAULT_INSIGHT_URL = "https://www.leading.co.kr/news/insight"
DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    )
}


def _extract_date(text: str) -> str:
    m = re.search(r"(\d{4})[-./](\d{2})[-./](\d{2})", text or "")
    if m:
        return f"{m.group(1)}{m.group(2)}{m.group(3)}"
    m8 = re.search(r"(20\d{6})", text or "")
    return m8.group(1) if m8 else ""


def scrape_leading(cfg: dict) -> list[dict]:
    if isinstance(cfg, list):
        cfg = {"urls": cfg}
    elif isinstance(cfg, str):
        cfg = {"url": cfg}
    cfg.setdefault("base_url", "https://www.leading.co.kr")
    cfg.setdefault("firm_id", 16)
    cfg.setdefault("firm_nm", "리딩투자증권")
    requests.packages.urllib3.disable_warnings()

    raw_urls = cfg.get("urls", [cfg.get("url", DEFAULT_INSIGHT_URL)])
    target_urls = []
    for u in raw_urls:
        if not u:
            continue
        # 구 /board/EquityResearch/list 경로는 404이므로 새 /news/insight로 자동 치환
        if "/board/EquityResearch/" in u:
            u = DEFAULT_INSIGHT_URL
        if u not in target_urls:
            target_urls.append(u)
    if not target_urls:
        target_urls = [DEFAULT_INSIGHT_URL]

    result = []
    seen_urls = set()
    with requests.Session() as sess:
        sess.headers.update(cfg.get("headers") or DEFAULT_HEADERS)
        for board_order, url in enumerate(target_urls):
            try:
                resp = sess.get(url, timeout=30, verify=False)
                resp.raise_for_status()
            except Exception:
                continue

            soup = BeautifulSoup(resp.text, "html.parser")
            detail_links = []
            for a_tag in soup.find_all("a", href=True):
                href = a_tag["href"].strip()
                if re.match(r"^/news/insight/\d+", href):
                    full_detail = urljoin(cfg["base_url"], href)
                    if full_detail not in seen_urls:
                        seen_urls.add(full_detail)
                        detail_links.append((full_detail, " ".join(a_tag.get_text(" ", strip=True).split())))

            for detail_url, card_text in detail_links:
                try:
                    dresp = sess.get(detail_url, timeout=30, verify=False)
                    dresp.raise_for_status()
                    dsoup = BeautifulSoup(dresp.text, "html.parser")

                    pdf_href = ""
                    pdf_name = ""
                    for a_tag in dsoup.find_all("a", href=True):
                        h = a_tag["href"].strip()
                        if ".pdf" in h.lower() or "/attachments/" in h.lower():
                            pdf_href = urljoin(cfg["base_url"], h)
                            pdf_name = a_tag.get_text(strip=True)
                            break
                    if not pdf_href:
                        continue

                    h2 = dsoup.find("h2")
                    title = h2.get_text(" ", strip=True) if h2 else card_text[:120]
                    report_date = _extract_date(dsoup.get_text(" ", strip=True)) or _extract_date(pdf_name) or _extract_date(card_text)

                    result.append(
                        dict(
                            firm_id=cfg["firm_id"],
                            board_id=board_order,
                            firm_nm=cfg["firm_nm"],
                            report_date=report_date,
                            telegram_url=pdf_href,
                            pdf_file_url=pdf_href,
                            source_url=detail_url,
                            article_title=title or "No Title",
                            save_at=datetime.now(timezone(timedelta(hours=9))).isoformat(),
                            report_unique_key=pdf_href,
                        )
                    )
                except Exception:
                    continue

    print(f"[leading] {len(result)} articles collected", file=sys.stderr)
    return result
