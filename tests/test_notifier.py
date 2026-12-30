import asyncio
import json
import threading
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from grid_telemetry.notifier import LABELS, Incident, build_message, notify_once
from grid_telemetry.substation import FAULTS
from grid_telemetry.telegram import TelegramError, send_message

START = datetime(2026, 1, 1, 12, tzinfo=UTC)


def incident(number=7, kind="overheat", value=95.94, lasted=None, opening_sent=False):
    closed_at = START + timedelta(seconds=lasted) if lasted else None
    return Incident(number, f"PS-{number:04d}", kind, value, START, closed_at, opening_sent)


def test_every_fault_has_a_label():
    assert set(LABELS) == set(FAULTS)


def test_messages_for_each_stage():
    assert build_message([incident()]) == (
        "🔴 PS-0007: transformer overheating (95.9 °C), since 12:00:00 UTC"
    )
    assert build_message([incident(lasted=25, opening_sent=True)]) == (
        "🟢 PS-0007: transformer overheating (95.9 °C) is over, lasted 25 s"
    )
    assert build_message([incident(kind="silence", value=None, lasted=25)]) == (
        "🟡 PS-0007: connection lost is over, lasted 25 s"
    )


def test_many_incidents_fit_in_one_short_message():
    text = build_message([incident(n) for n in range(1, 1001)])
    assert text == (
        "🔴 transformer overheating, started: 1000 (PS-0001, PS-0002, PS-0003 and 997 more)"
    )


def run_notify(incidents, send_error=None):
    calls = []

    async def fetch():
        return incidents

    async def send(text):
        calls.append("send")
        if send_error:
            raise send_error

    async def mark_sent(sent):
        calls.append("mark")

    try:
        asyncio.run(notify_once(fetch, send, mark_sent))
    except TelegramError:
        calls.append("error")
    return calls


def test_incident_is_marked_only_after_it_was_sent():
    assert run_notify([incident()]) == ["send", "mark"]
    assert run_notify([incident()], TelegramError("down", 5)) == ["send", "error"]
    assert run_notify([]) == []


@pytest.fixture
def telegram():
    """A local server that pretends to be Telegram."""

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            server.received = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            status, body = server.reply
            self.send_response(status)
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    server.url = f"http://127.0.0.1:{server.server_port}"
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield server
    server.shutdown()
    server.server_close()


def test_message_is_sent(telegram):
    telegram.reply = (200, b'{"ok": true}')
    send_message("SECRET", "42", "hello", telegram.url)
    assert telegram.received == {"chat_id": "42", "text": "hello"}


@pytest.mark.parametrize(
    ("status", "body", "retry_after"),
    [
        (429, b'{"description": "Too Many Requests", "parameters": {"retry_after": 17}}', 17),
        (502, b"<html>Bad Gateway</html>", 5),
    ],
)
def test_failure_says_when_to_retry_and_hides_the_token(telegram, status, body, retry_after):
    telegram.reply = (status, body)
    with pytest.raises(TelegramError) as caught:
        send_message("SECRET", "42", "hello", telegram.url)
    assert caught.value.retry_after == retry_after
    assert "SECRET" not in str(caught.value)


def test_no_connection_is_a_telegram_error():
    with pytest.raises(TelegramError):
        send_message("SECRET", "42", "hello", "http://127.0.0.1:1")
