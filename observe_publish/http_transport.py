import os
from collections.abc import Callable, Mapping

CONNECT_TIMEOUT_SECONDS = 5
READ_TIMEOUT_SECONDS = 10
OBSERVE_CUSTOMER_ID = os.environ.get("OBSERVE_CUSTOMER_ID", "000000000000")
OBSERVE_HTTP_URL = f"https://{OBSERVE_CUSTOMER_ID}.collect.observeinc.com/v1/http"


class HttpTransport:
    def __init__(self, post: Callable[..., object], bearer_token: str):
        if not isinstance(bearer_token, str) or not bearer_token:
            raise ValueError("Observe bearer token is required")
        self._post = post
        self._authorization = f"Bearer {bearer_token}"

    def post(self, url: str, *, data: bytes, headers: Mapping[str, str]) -> object:
        request_headers = dict(headers)
        request_headers.update(
            {
                "Authorization": self._authorization,
                "Content-Encoding": "gzip",
                "Content-Type": "application/x-ndjson",
            }
        )
        try:
            return self._post(
                url,
                data=data,
                headers=request_headers,
                timeout=(CONNECT_TIMEOUT_SECONDS, READ_TIMEOUT_SECONDS),
                allow_redirects=False,
            )
        except Exception as error:
            kind = type(error).__name__.lower()
            return {"error": "timeout" if "timeout" in kind else "network_error"}
