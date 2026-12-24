"""Errors the client sees, in the OpenAI error format so the official SDK parses them."""

from __future__ import annotations

from typing import Any

from fastapi.responses import JSONResponse


class GatewayError(Exception):
    def __init__(
        self,
        status: int,
        message: str,
        *,
        code: str,
        type_: str = "invalid_request_error",
        param: str | None = None,
        retry_after_s: float | None = None,
        retry: bool | None = None,
    ) -> None:
        super().__init__(message)
        self.status = status
        self.code = code
        self.body: dict[str, Any] = {
            "error": {"message": message, "type": type_, "param": param, "code": code}
        }
        self.headers: dict[str, str] = {}
        if retry_after_s is not None:
            self.headers["retry-after"] = str(max(1, round(retry_after_s)))
            self.headers["retry-after-ms"] = str(max(1, round(retry_after_s * 1000)))
        if retry is not None:
            # The official SDKs obey this header, so a spent budget is not hammered by retries.
            self.headers["x-should-retry"] = "true" if retry else "false"

    def response(self) -> JSONResponse:
        return JSONResponse(self.body, status_code=self.status, headers=self.headers)


class UpstreamRejected(GatewayError):
    """The provider refused the request itself, so its own answer goes back to the client."""

    def __init__(self, status: int, body: dict[str, Any]) -> None:
        super().__init__(status, "upstream rejected the request", code="upstream_rejected")
        self.body = body
