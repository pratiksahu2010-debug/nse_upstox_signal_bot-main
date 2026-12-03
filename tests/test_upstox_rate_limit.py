import pytest

from app.upstox import Budget, UpstoxClient, UpstoxRateLimited


def test_retry_after_keeps_provider_delay_above_old_cap():
    assert UpstoxClient._retry_after("75", 2.0) == 75.0


def test_budget_opens_fail_fast_shared_circuit_until_retry_after():
    budget = Budget(100, 1000, 5000)
    budget.defer(45.0)

    assert budget.is_deferred()
    with pytest.raises(UpstoxRateLimited) as exc:
        budget.acquire()
    assert exc.value.retry_after >= 44.0


def test_http_429_is_not_retried_and_opens_shared_circuit(monkeypatch):
    class Response:
        status_code = 429
        headers = {"Retry-After": "45"}

        @staticmethod
        def json():
            return {"errors": [{"errorCode": "UDAPI10005"}]}

    class Session:
        def __init__(self):
            self.calls = 0

        def get(self, *args, **kwargs):
            self.calls += 1
            return Response()

    budget = Budget(100, 1000, 5000)
    client = UpstoxClient(token="test-token", budget=budget)
    session = Session()
    monkeypatch.setattr(client, "_session", lambda: session)

    with pytest.raises(UpstoxRateLimited):
        client._get("/v3/test", retries=3)

    assert session.calls == 1
    assert budget.is_deferred()
    with pytest.raises(UpstoxRateLimited):
        budget.acquire()
    assert client.diagnostics()["last_error"] == "429 rate limited code=UDAPI10005"
