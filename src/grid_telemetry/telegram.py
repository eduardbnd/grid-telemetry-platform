"""A minimal Telegram Bot API client."""

import json
import urllib.error
import urllib.request


class TelegramError(Exception):
    def __init__(self, message: str, retry_after: float) -> None:
        super().__init__(message)
        self.retry_after = retry_after


def send_message(
    token: str, chat_id: str, text: str, api_url: str = "https://api.telegram.org"
) -> None:
    # The URL contains the token, so it must never appear in logs or errors.
    request = urllib.request.Request(
        f"{api_url}/bot{token}/sendMessage",
        data=json.dumps({"chat_id": chat_id, "text": text}).encode(),
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=10):
            return
    except urllib.error.HTTPError as error:
        try:
            body = json.load(error)
        except ValueError:
            body = {}
        retry_after = body.get("parameters", {}).get("retry_after", 5)
        reason = f"{error.code} {body.get('description', error.reason)}"
    except OSError as error:
        reason, retry_after = repr(error), 5
    raise TelegramError(reason, retry_after)
