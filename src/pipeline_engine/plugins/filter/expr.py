"""Safe expression compiler used by the filter plugin.

Expressions are parsed with :mod:`ast` and compiled into nested closures; nothing is
ever passed to ``eval``. Only a whitelisted subset of Python syntax is accepted.

Semantics:
* Bare names are record fields (``amount``), attributes/subscripts go deeper
  (``user.geo.country``, ``tags[0]``, ``field("odd-key")``). Missing fields are ``null``.
* ``true/false/null`` (and Python's ``True/False/None``) are literals.
* Ordering comparisons (``< <= > >=``) involving ``null`` are false; arithmetic with
  ``null`` yields ``null``. Comparing incompatible types (``"abc" > 100``) raises
  :class:`EvaluationError` -- the record is dead-lettered, not silently dropped.
"""

from __future__ import annotations

import ast
import operator
import re
from collections.abc import Callable
from typing import Any

from pipeline_engine.sdk import MISSING, get_path

Fn = Callable[[dict[str, Any]], Any]


class ExpressionError(ValueError):
    """The expression is invalid (raised at config validation time)."""


class EvaluationError(Exception):
    """The expression could not be evaluated for a given record."""


_LITERALS = {"true": True, "True": True, "false": False, "False": False, "null": None, "None": None}
_ORDER_OPS = {ast.Lt: operator.lt, ast.LtE: operator.le, ast.Gt: operator.gt, ast.GtE: operator.ge}
_ARITH_OPS = {
    ast.Add: operator.add,
    ast.Sub: operator.sub,
    ast.Mult: operator.mul,
    ast.Div: operator.truediv,
    ast.FloorDiv: operator.floordiv,
    ast.Mod: operator.mod,
}
_OP_SYMBOLS = {ast.Lt: "<", ast.LtE: "<=", ast.Gt: ">", ast.GtE: ">=", ast.Eq: "==", ast.NotEq: "!=",
               ast.In: "in", ast.NotIn: "not in", ast.Is: "is", ast.IsNot: "is not"}


def _attr(value: Any, name: str) -> Any:
    return value.get(name) if isinstance(value, dict) else None


def _item(value: Any, key: Any) -> Any:
    if isinstance(value, dict):
        return value.get(key)
    if isinstance(value, (list, tuple, str)) and isinstance(key, int) and not isinstance(key, bool):
        return value[key] if -len(value) <= key < len(value) else None
    return None


def _null_safe(fn: Callable[..., Any], name: str) -> Callable[..., Any]:
    def call(*args: Any) -> Any:
        if any(a is None for a in args):
            return None
        try:
            return fn(*args)
        except (TypeError, ValueError, AttributeError) as exc:
            raise EvaluationError(f"{name}() failed: {exc}") from None

    return call


def _lower(v: Any) -> str:
    if not isinstance(v, str):
        raise TypeError(f"expected a string, got {type(v).__name__}")
    return v.lower()


def _upper(v: Any) -> str:
    if not isinstance(v, str):
        raise TypeError(f"expected a string, got {type(v).__name__}")
    return v.upper()


def _strip(v: Any) -> str:
    if not isinstance(v, str):
        raise TypeError(f"expected a string, got {type(v).__name__}")
    return v.strip()


_FUNCTIONS: dict[str, Callable[..., Any]] = {
    "len": _null_safe(len, "len"),
    "lower": _null_safe(_lower, "lower"),
    "upper": _null_safe(_upper, "upper"),
    "strip": _null_safe(_strip, "strip"),
    "str": _null_safe(str, "str"),
    "int": _null_safe(int, "int"),
    "float": _null_safe(float, "float"),
    "abs": _null_safe(abs, "abs"),
    "round": _null_safe(round, "round"),
    "min": _null_safe(min, "min"),
    "max": _null_safe(max, "max"),
    "startswith": _null_safe(lambda s, p: str(s).startswith(p), "startswith"),
    "endswith": _null_safe(lambda s, p: str(s).endswith(p), "endswith"),
}
_SPECIAL = {"exists", "field", "matches", "coalesce"}
FUNCTION_NAMES = sorted([*_FUNCTIONS, *_SPECIAL])


def compile_expression(source: str) -> Fn:
    """Compile ``source`` into ``fn(record_data) -> value``. Raises ExpressionError."""
    text = source.strip()
    if not text:
        raise ExpressionError("expression is empty")
    try:
        tree = ast.parse(text, mode="eval")
    except SyntaxError as exc:
        raise ExpressionError(f"invalid expression {text!r}: {exc.msg} (column {exc.offset})") from None
    return _Compiler(text).compile(tree.body)


class _Compiler:
    def __init__(self, source: str) -> None:
        self.source = source

    def fail(self, node: ast.AST, message: str) -> ExpressionError:
        col = getattr(node, "col_offset", None)
        where = f" at column {col + 1}" if col is not None else ""
        return ExpressionError(f"{message}{where} in {self.source!r}")

    def compile(self, node: ast.AST) -> Fn:
        method = getattr(self, f"c_{type(node).__name__}", None)
        if method is None:
            raise self.fail(node, f"unsupported syntax '{type(node).__name__}'")
        return method(node)

    # literals and lookups --------------------------------------------------
    def c_Constant(self, node: ast.Constant) -> Fn:
        value = node.value
        if not (value is None or isinstance(value, (bool, int, float, str))):
            raise self.fail(node, f"unsupported literal {value!r}")
        return lambda d: value

    def c_Name(self, node: ast.Name) -> Fn:
        name = node.id
        if name in _LITERALS:
            value = _LITERALS[name]
            return lambda d: value
        return lambda d: d.get(name)

    def c_Attribute(self, node: ast.Attribute) -> Fn:
        base = self.compile(node.value)
        attr = node.attr
        return lambda d: _attr(base(d), attr)

    def c_Subscript(self, node: ast.Subscript) -> Fn:
        if isinstance(node.slice, ast.Slice):
            raise self.fail(node, "slices are not supported")
        base = self.compile(node.value)
        key = self.compile(node.slice)
        return lambda d: _item(base(d), key(d))

    def _sequence(self, node: ast.List | ast.Tuple | ast.Set) -> Fn:
        items = [self.compile(e) for e in node.elts]
        if all(isinstance(e, ast.Constant) for e in node.elts):
            const = tuple(e.value for e in node.elts)  # type: ignore[attr-defined]
            return lambda d: const
        return lambda d: tuple(f(d) for f in items)

    c_List = c_Tuple = c_Set = _sequence

    # boolean logic -------------------------------------------------------------
    def c_BoolOp(self, node: ast.BoolOp) -> Fn:
        parts = [self.compile(v) for v in node.values]
        if isinstance(node.op, ast.And):
            return lambda d: all(p(d) for p in parts)
        return lambda d: any(p(d) for p in parts)

    def c_UnaryOp(self, node: ast.UnaryOp) -> Fn:
        operand = self.compile(node.operand)
        if isinstance(node.op, ast.Not):
            return lambda d: not operand(d)
        if isinstance(node.op, (ast.USub, ast.UAdd)):
            sign = -1 if isinstance(node.op, ast.USub) else 1

            def neg(d: dict[str, Any]) -> Any:
                v = operand(d)
                if v is None:
                    return None
                if isinstance(v, bool) or not isinstance(v, (int, float)):
                    raise EvaluationError(f"cannot negate {type(v).__name__} {v!r}")
                return sign * v

            return neg
        raise self.fail(node, f"unsupported operator '{type(node.op).__name__}'")

    def c_IfExp(self, node: ast.IfExp) -> Fn:
        test, body, orelse = self.compile(node.test), self.compile(node.body), self.compile(node.orelse)
        return lambda d: body(d) if test(d) else orelse(d)

    # arithmetic ----------------------------------------------------------------
    def c_BinOp(self, node: ast.BinOp) -> Fn:
        op = _ARITH_OPS.get(type(node.op))
        if op is None:
            raise self.fail(node, f"unsupported operator '{type(node.op).__name__}'")
        left, right = self.compile(node.left), self.compile(node.right)

        def arith(d: dict[str, Any]) -> Any:
            a, b = left(d), right(d)
            if a is None or b is None:
                return None
            try:
                return op(a, b)
            except (TypeError, ZeroDivisionError) as exc:
                raise EvaluationError(f"{a!r} {type(node.op).__name__} {b!r}: {exc}") from None

        return arith

    # comparisons ---------------------------------------------------------------
    def c_Compare(self, node: ast.Compare) -> Fn:
        operands = [self.compile(node.left), *(self.compile(c) for c in node.comparators)]
        checks = [self._comparison(op) for op in node.ops]

        def compare(d: dict[str, Any]) -> bool:
            left = operands[0](d)
            for check, right_fn in zip(checks, operands[1:], strict=True):
                right = right_fn(d)
                if not check(left, right):
                    return False
                left = right
            return True

        return compare

    def _comparison(self, op: ast.cmpop) -> Callable[[Any, Any], bool]:
        symbol = _OP_SYMBOLS.get(type(op), type(op).__name__)
        if isinstance(op, ast.Eq):
            return operator.eq
        if isinstance(op, ast.NotEq):
            return operator.ne
        if isinstance(op, ast.Is):
            return operator.is_
        if isinstance(op, ast.IsNot):
            return operator.is_not
        if type(op) in _ORDER_OPS:
            fn = _ORDER_OPS[type(op)]

            def ordered(a: Any, b: Any) -> bool:
                if a is None or b is None:
                    return False
                try:
                    return fn(a, b)
                except TypeError:
                    raise EvaluationError(
                        f"cannot compare {type(a).__name__} {a!r} {symbol} {type(b).__name__} {b!r}"
                    ) from None

            return ordered
        if isinstance(op, (ast.In, ast.NotIn)):
            negate = isinstance(op, ast.NotIn)

            def contains(a: Any, b: Any) -> bool:
                if b is None:
                    return negate
                try:
                    return (a in b) != negate
                except TypeError:
                    raise EvaluationError(f"cannot test {a!r} {symbol} {type(b).__name__}") from None

            return contains
        raise ExpressionError(f"unsupported comparison '{symbol}' in {self.source!r}")

    # functions -----------------------------------------------------------------
    def _const_str(self, node: ast.Call, index: int) -> str:
        if len(node.args) <= index or not (
            isinstance(node.args[index], ast.Constant) and isinstance(node.args[index].value, str)
        ):
            raise self.fail(node, f"argument {index + 1} of {node.func.id}() must be a string literal")  # type: ignore[attr-defined]
        return node.args[index].value  # type: ignore[attr-defined]

    def c_Call(self, node: ast.Call) -> Fn:
        if not isinstance(node.func, ast.Name):
            raise self.fail(node, "only plain function calls are allowed (e.g. lower(name), not name.lower())")
        name = node.func.id
        if node.keywords:
            raise self.fail(node, f"{name}() does not accept keyword arguments")
        if name == "exists":
            path = self._const_str(node, 0)
            return lambda d: get_path(d, path) is not MISSING
        if name == "field":
            path = self._const_str(node, 0)
            if path in ("",):
                raise self.fail(node, "field() needs a non-empty name")
            return lambda d: d[path] if path in d else (v if (v := get_path(d, path)) is not MISSING else None)
        if name == "matches":
            if len(node.args) != 2:
                raise self.fail(node, "matches(value, 'regex') takes exactly 2 arguments")
            pattern = self._const_str(node, 1)
            try:
                regex = re.compile(pattern)
            except re.error as exc:
                raise self.fail(node, f"invalid regex {pattern!r}: {exc}") from None
            value = self.compile(node.args[0])

            def matches(d: dict[str, Any]) -> bool:
                v = value(d)
                return v is not None and regex.search(v if isinstance(v, str) else str(v)) is not None

            return matches
        if name == "coalesce":
            args = [self.compile(a) for a in node.args]

            def coalesce(d: dict[str, Any]) -> Any:
                for a in args:
                    v = a(d)
                    if v is not None:
                        return v
                return None

            return coalesce
        fn = _FUNCTIONS.get(name)
        if fn is None:
            raise self.fail(node, f"unknown function '{name}' (available: {', '.join(FUNCTION_NAMES)})")
        args = [self.compile(a) for a in node.args]
        return lambda d: fn(*(a(d) for a in args))
