import app.telegram as telegram


class _Response:
    status_code = 200
    @staticmethod
    def json(): return {"ok": True, "result": {"message_id": 99}}


def test_send_batch_groups_alerts_and_preserves_feedback_buttons(monkeypatch):
    calls = []
    monkeypatch.setattr(telegram, "DRY_RUN", False)
    monkeypatch.setattr(telegram, "TELEGRAM_TOKEN", "test-token")
    monkeypatch.setattr(telegram, "TELEGRAM_CHAT_ID", "123")
    monkeypatch.setattr(telegram, "_last", [0.0])
    monkeypatch.setattr(telegram.time, "sleep", lambda *_: None)
    monkeypatch.setattr(telegram.requests, "post",
        lambda url, json, timeout: (calls.append(json) or _Response()))
    items = [{"text": f"<b>ALERT {i}</b>\nEntry 100\nStop 99", "signal_id": i}
             for i in range(1, 18)]
    results = telegram.send_batch(items)
    assert results == [True] * 17
    assert len(calls) == 3
    assert [len(call["reply_markup"]["inline_keyboard"]) for call in calls] == [8, 8, 1]
    callbacks = [button["callback_data"] for call in calls
                 for row in call["reply_markup"]["inline_keyboard"] for button in row]
    assert "fb:1:GOOD" in callbacks
    assert "fb:17:SKIP" in callbacks
    assert all(len(call["text"]) <= 3500 for call in calls)


def test_send_batch_keeps_individual_alert_results_for_failed_group(monkeypatch):
    calls = []
    monkeypatch.setattr(telegram, "DRY_RUN", False)
    monkeypatch.setattr(telegram, "TELEGRAM_TOKEN", "test-token")
    monkeypatch.setattr(telegram, "TELEGRAM_CHAT_ID", "123")
    monkeypatch.setattr(telegram, "_last", [0.0])
    monkeypatch.setattr(telegram.time, "sleep", lambda *_: None)
    class Response:
        def __init__(self, ok): self.status_code, self.ok = 200, ok
        def json(self): return {"ok": self.ok, "result": {"message_id": 1}}
    def post(url, json, timeout):
        calls.append(json)
        return Response(len(calls) != 1)
    monkeypatch.setattr(telegram.requests, "post", post)
    results = telegram.send_batch([
        {"text": f"<b>Alert {i}</b>", "signal_id": i} for i in range(1, 10)
    ])
    assert results == [False] * 8 + [True]
