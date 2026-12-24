"""Pattern-based removal of personal data from prompts before they leave the gateway.

Checksums keep ordinary numbers from being taken for card numbers or IBANs. Patterns cannot find
names or addresses. This is a filter for structured identifiers, not an anonymiser.
"""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Callable
from typing import Any


def _luhn(text: str) -> bool:
    digits = [int(c) for c in text if c.isdigit()]
    if not 13 <= len(digits) <= 19:
        return False
    doubled = [d if i % 2 == 0 else d * 2 - 9 * (d > 4) for i, d in enumerate(reversed(digits))]
    return sum(doubled) % 10 == 0


def _iban(text: str) -> bool:
    compact = text.replace(" ", "")
    if not 15 <= len(compact) <= 34:
        return False
    rotated = compact[4:] + compact[:4]
    return int("".join(str(int(c, 36)) for c in rotated)) % 97 == 1


def _phone(text: str) -> bool:
    return 9 <= sum(c.isdigit() for c in text) <= 15


# Order matters: a card number would otherwise be taken for a phone number.
_RULES: tuple[tuple[str, re.Pattern[str], Callable[[str], bool] | None], ...] = (
    ("EMAIL", re.compile(r"\b[\w.+-]{1,64}@(?:[\w-]{1,63}\.){1,8}[A-Za-z]{2,24}\b"), None),
    ("API_KEY", re.compile(r"\b(?:sk|pk|ghp|gho|xox[bp]|AKIA)[-_A-Za-z0-9]{16,200}\b"), None),
    ("IBAN", re.compile(r"\b[A-Z]{2}\d{2}(?: ?[A-Z0-9]{4}){2,7}(?: ?[A-Z0-9]{1,3})?\b"), _iban),
    ("CARD", re.compile(r"(?<![\d-])\d(?:[ -]?\d){12,18}(?![\d-])"), _luhn),
    ("SSN", re.compile(r"(?<![\d-])(?!000|666|9)\d{3}-(?!00)\d{2}-(?!0000)\d{4}(?![\d-])"), None),
    (
        "PHONE",
        re.compile(
            r"(?<![\w+])\+\d{1,3}(?:[ .-]?\(?\d{2,8}\)?){1,5}(?!\w)"  # international
            r"|(?<![\w.+-])(?:\(\d{3}\) ?|\d{3}[ .-])\d{3}[ .-]\d{4}(?![\w-])"  # North America
            r"|(?<![\w.+-])0\d{2,4}[ -]\d{6,8}(?![\w-])"  # national with trunk prefix
        ),
        _phone,
    ),
)


def redact_text(text: str, found: Counter[str]) -> str:
    for kind, pattern, valid in _RULES:

        def replace(
            match: re.Match[str], kind: str = kind, valid: Callable[[str], bool] | None = valid
        ) -> str:
            if valid is not None and not valid(match.group()):
                return match.group()
            found[kind] += 1
            return f"[{kind}]"

        text = pattern.sub(replace, text)
    return text


def redact_body(body: dict[str, Any]) -> tuple[dict[str, Any], Counter[str]]:
    """Return a copy with message text and earlier tool-call arguments redacted."""
    found: Counter[str] = Counter()
    messages = []
    for original in body["messages"]:
        message = dict(original)
        content = message.get("content")
        if isinstance(content, str):
            message["content"] = redact_text(content, found)
        elif isinstance(content, list):
            message["content"] = [
                part | {"text": redact_text(part["text"], found)}
                if isinstance(part.get("text"), str)
                else part
                for part in content
            ]
        if message.get("tool_calls"):
            message["tool_calls"] = [_redact_call(call, found) for call in message["tool_calls"]]
        messages.append(message)
    return body | {"messages": messages}, found


def _redact_call(call: Any, found: Counter[str]) -> Any:
    if not isinstance(call, dict) or not isinstance(call.get("function"), dict):
        return call
    function = call["function"]
    if not isinstance(function.get("arguments"), str):
        return call
    return call | {"function": function | {"arguments": redact_text(function["arguments"], found)}}
