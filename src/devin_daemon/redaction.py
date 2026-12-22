import re
from collections.abc import Mapping

REDACTED = "[REDACTED]"
_SENSITIVE = re.compile(r"(api[_-]?key|token|password|authorization|secret)", re.I)
_INLINE = re.compile(r'(?i)\b([\w.-]*(?:api[_-]?key|token|password|authorization|secret)[\w.-]*)\b(["\']?\s*[:=]\s*)(?:"[^"]*"|\'[^\']*\'|(?:bearer\s+)?[^\s,;}]+)')


def redact(value):
    if isinstance(value, Mapping):
        return {str(k): REDACTED if _SENSITIVE.search(str(k)) else redact(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [redact(v) for v in value]
    if isinstance(value, str):
        return _INLINE.sub(lambda m: m.group(1) + m.group(2) + REDACTED, value)
    return value
