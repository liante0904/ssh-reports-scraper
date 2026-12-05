import json
from unittest.mock import MagicMock

from scrapers import imfn_core


class _FakeResponse:
    def __init__(self, status_code: int, payload):
        self.status_code = status_code
        self.content = json.dumps(payload).encode("utf-8")


def test_scrape_imfn_empty_config_returns_empty():
    assert imfn_core.scrape_imfn({}) == []
    assert imfn_core.scrape_imfn("") == []


def test_scrape_imfn_parses_session_and_attachment_response(monkeypatch):
    posted_calls = []

    class FakeSession:
        def __init__(self):
            self.headers = {}

        def post(self, url, headers=None, data=None, timeout=None, verify=None):
            posted_calls.append((url, data))
            if url.endswith("PrivateSecuerKey.jsp"):
                return _FakeResponse(200, {"ok": True})
            if data.get("tr_cd") == "db/board/TWBBACL/board_list":
                if data.get("bid") == "R_E08" and data.get("cur_page") == "1":
                    return _FakeResponse(
                        200,
                        [[{
                            "bid": "R_E08",
                            "aid": "12345",
                            "reg_dt": "2026-12-04",
                            "title": "반도체 업황 점검",
                            "username": "홍길동",
                        }]],
                    )
                return _FakeResponse(200, [[]])
            if data.get("tr_cd") == "db/research/twbbacl_attach":
                return _FakeResponse(
                    200,
                    [[{"file_dir": "2026/12", "file_name": "report.pdf"}]],
                )
            return _FakeResponse(404, {})

    monkeypatch.setattr(imfn_core.requests, "Session", FakeSession)
    monkeypatch.setattr(imfn_core, "_jitter", lambda *a, **kw: None)
    monkeypatch.setattr(imfn_core, "_page_gap", lambda *a, **kw: None)

    results = imfn_core.scrape_imfn({"url": "https://www.imfnsec.com"})

    assert len(results) == 1
    row = results[0]
    assert row["firm_id"] == 18
    assert row["firm_nm"] == "IM증권"
    assert row["report_date"] == "20261204"
    assert row["article_title"] == "반도체 업황 점검"
    assert row["writer"] == "홍길동"
    assert row["pdf_file_url"] == "https://www.imfnsec.com/upload/2026/12/report.pdf"
    assert any(url.endswith("PrivateSecuerKey.jsp") for url, _ in posted_calls)


def test_scrape_imfn_handles_non_200_gracefully(monkeypatch):
    fake_session = MagicMock()
    fake_session.headers = {}
    fake_session.post.return_value = _FakeResponse(503, {})

    monkeypatch.setattr(imfn_core.requests, "Session", lambda: fake_session)
    monkeypatch.setattr(imfn_core, "_jitter", lambda *a, **kw: None)
    monkeypatch.setattr(imfn_core, "_page_gap", lambda *a, **kw: None)

    assert imfn_core.scrape_imfn(["https://www.imfnsec.com"]) == []
