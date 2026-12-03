import asyncio

from app.market_stream import UpstoxMarketStream


class _Client:
    def _get(self, path, retries=1):
        assert path == "/v3/feed/market-data-feed/authorize"
        return {"data": {"authorized_redirect_uri": "wss://example.invalid/feed?code=one-time"}}


class _Socket:
    def __init__(self, stream):
        self.stream = stream

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def send(self, payload):
        self.stream._stop.set()


def test_v3_websocket_uses_documented_accept_header(monkeypatch):
    import app.market_stream as market_stream

    stream = UpstoxMarketStream(_Client())
    stream.set_keys(["NSE_INDEX|Nifty 50"])
    captured = {}

    def fake_connect(uri, **kwargs):
        captured["uri"] = uri
        captured.update(kwargs)
        return _Socket(stream)

    monkeypatch.setattr(market_stream.websockets, "connect", fake_connect)

    asyncio.run(stream._run())

    assert captured["uri"].startswith("wss://")
    assert captured["extra_headers"] == {"Accept": "*/*"}


def test_handshake_status_supports_websockets_12_exception_shape():
    from types import SimpleNamespace

    exc = SimpleNamespace(status_code=403)
    assert UpstoxMarketStream._handshake_status(exc) == 403


def test_handshake_status_supports_websockets_13_exception_shape():
    from types import SimpleNamespace

    exc = SimpleNamespace(response=SimpleNamespace(status_code=401))
    assert UpstoxMarketStream._handshake_status(exc) == 401


def test_handshake_status_returns_none_for_non_http_errors():
    assert UpstoxMarketStream._handshake_status(RuntimeError("network down")) is None


def test_auth_rejections_use_long_cooldown():
    assert UpstoxMarketStream._retry_delay(401, 1) == 300.0
    assert UpstoxMarketStream._retry_delay(403, 30) == 300.0


def test_transient_failures_keep_bounded_exponential_backoff():
    assert UpstoxMarketStream._retry_delay(None, 1) == 1.0
    assert UpstoxMarketStream._retry_delay(None, 8) == 8.0
    assert UpstoxMarketStream._retry_delay(None, 60) == 30.0


def test_handshake_metadata_extracts_safe_provider_request_id():
    from types import SimpleNamespace
    response = SimpleNamespace(
        headers={"x-request-id": "upstox-request-123", "server": "edge-gateway",
                 "content-type": "text/plain"},
        reason_phrase="Forbidden",
    )
    metadata = UpstoxMarketStream._handshake_metadata(SimpleNamespace(response=response))
    assert metadata == {"request_id": "upstox-request-123",
                        "server": "edge-gateway", "reason": "Forbidden"}


def test_handshake_metadata_handles_missing_headers():
    assert UpstoxMarketStream._handshake_metadata(RuntimeError("denied")) == {
        "request_id": None, "server": None, "reason": None,
    }
