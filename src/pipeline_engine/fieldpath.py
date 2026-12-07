"""Dotted field-path helpers for plugins working on nested records (``user.geo.country``)."""

from __future__ import annotations

from typing import Any


class _Missing:
    __slots__ = ()

    def __repr__(self) -> str:
        return "MISSING"

    def __bool__(self) -> bool:
        return False


MISSING: Any = _Missing()


def split_path(path: str) -> tuple[str, ...]:
    return tuple(path.split(".")) if path else ()


def get_path(data: Any, path: str | tuple[str, ...], default: Any = MISSING) -> Any:
    """Return the value at ``path`` or ``default`` if any segment is absent."""
    parts = split_path(path) if isinstance(path, str) else path
    cur = data
    for part in parts:
        if isinstance(cur, dict):
            if part not in cur:
                return default
            cur = cur[part]
        elif isinstance(cur, list) and part.lstrip("-").isdigit():
            idx = int(part)
            if not -len(cur) <= idx < len(cur):
                return default
            cur = cur[idx]
        else:
            return default
    return cur


class CopyOnWrite:
    """Mutate a record's data without touching the original (shallow copies along paths)."""

    __slots__ = ("data", "_copied")

    def __init__(self, data: dict[str, Any]) -> None:
        self.data = dict(data)
        self._copied: set[int] = {id(self.data)}

    def _parent(self, parts: tuple[str, ...], create: bool) -> dict[str, Any] | None:
        cur = self.data
        for part in parts[:-1]:
            nxt = cur.get(part, MISSING)
            if not isinstance(nxt, dict):
                if not create:
                    return None
                nxt = {}
            if id(nxt) not in self._copied:
                nxt = dict(nxt)
                self._copied.add(id(nxt))
            cur[part] = nxt
            cur = nxt
        return cur

    def get(self, parts: tuple[str, ...], default: Any = MISSING) -> Any:
        return get_path(self.data, parts, default)

    def set(self, parts: tuple[str, ...], value: Any) -> None:
        parent = self._parent(parts, create=True)
        assert parent is not None
        parent[parts[-1]] = value

    def pop(self, parts: tuple[str, ...], default: Any = MISSING) -> Any:
        if get_path(self.data, parts) is MISSING:
            return default
        parent = self._parent(parts, create=False)
        if parent is None:
            return default
        return parent.pop(parts[-1], default)
