import re
from urllib.parse import quote, unquote

from ._core import _fields

_RESERVED = {"trace_id", "span_id", "trace_flags"}
_VALID_KEY = re.compile(r"[a-zA-Z0-9!#$%&'*+.^_`|~-]+")


class Propagation:
    def __init__(self, *keys: str):
        for key in keys:
            if not _VALID_KEY.fullmatch(key) or key in _RESERVED:
                raise ValueError(f"Invalid baggage key {key!r}")
        self.keys = frozenset(keys)

    def inject(self, existing: str = "") -> str:
        values = _fields.get({})
        size = len(existing)
        if size >= 8192:
            return existing
        members = existing.split(",") if existing else []
        used = {member.partition("=")[0].strip() for member in members}
        additional = []
        for key in sorted(self.keys.intersection(values).difference(used)):
            value = values[key]
            if len(value) > 8192:
                continue
            member = f"{key}={quote(value, safe='')}"
            length = len(member) + int(size > 0)
            if size + length > 8192 or len(members) + len(additional) >= 64:
                continue
            additional.append(member)
            size += length
        return ",".join(([existing] if existing else []) + additional)

    def extract(self, *headers: str) -> dict[str, str]:
        result = {}
        size = count = 0
        for header in headers:
            for member in header[:8193].split(","):
                size += len(member)
                count += 1
                if size > 8192 or count > 64:
                    return result
                size += 1
                key, sep, value = member.partition(";")[0].partition("=")
                key = key.strip()
                if sep and key in self.keys:
                    result[key] = unquote(value.strip())
        return result
