from scrapers._http import create_session


def test_create_session_configures_retry_adapters_and_headers():
    with create_session(retries=3, backoff_factor=0.5, headers={"X-Test": "1"}) as sess:
        assert sess.headers["X-Test"] == "1"
        https_adapter = sess.get_adapter("https://example.com")
        http_adapter = sess.get_adapter("http://example.com")
        assert https_adapter.max_retries.total == 3
        assert http_adapter.max_retries.total == 3
        assert 503 in https_adapter.max_retries.status_forcelist
