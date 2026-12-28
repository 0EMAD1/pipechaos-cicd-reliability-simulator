"""Offline stdlib-only manifest parser and validator for PipeChaos.

Supports strict JSON (rejecting duplicate object keys and non-finite constants)
and a documented YAML subset (spaces-only indentation, block mappings/sequences,
inline flow lists/dicts, quoted and plain scalars, and comments). Rejects tabs
and unsupported YAML constructs (anchors, aliases, merge keys, multi-document
markers, tags, and block scalars) with line-numbered errors.
"""

from __future__ import annotations

import json
import math
from pathlib import Path
import re
from typing import Any

__all__ = [
    "PipeChaosError",
    "ManifestSyntaxError",
    "ManifestValidationError",
    "CycleError",
    "parse_yaml_subset",
    "parse_manifest_text",
    "validate_manifest",
    "load_manifest",
]

_ALLOWED_TOP_KEYS = frozenset({"name", "jobs"})
_ALLOWED_JOB_KEYS = frozenset(
    {"needs", "timeout_minutes", "retries", "cache_key", "matrix", "steps"}
)
_ALLOWED_STEP_KEYS = frozenset(
    {"id", "name", "duration_seconds", "timeout_minutes", "cache_key", "retries"}
)

_INT_RE = re.compile(r"^[+-]?[0-9]+$")
_FLOAT_RE = re.compile(
    r"^[+-]?(?:(?:[0-9]+\.[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?|[0-9]+[eE][+-]?[0-9]+)$"
)


class PipeChaosError(Exception):
    """Base exception for all PipeChaos errors."""


class ManifestSyntaxError(PipeChaosError):
    """Raised when a workflow manifest has invalid JSON or YAML-subset syntax."""


class ManifestValidationError(PipeChaosError):
    """Raised when a parsed workflow manifest violates the canonical schema."""


class CycleError(PipeChaosError):
    """Raised when a workflow dependency graph contains a cycle."""

    def __init__(self, cycle_path: list[str], message: str | None = None) -> None:
        self.cycle_path: list[str] = list(cycle_path)
        formatted = " -> ".join(self.cycle_path)
        if message is None:
            message = f"Dependency cycle detected: {formatted}"
        super().__init__(message)


class _LineStream:
    """Mutable cursor over preprocessed (lineno, indent, text) lines."""

    def __init__(self, lines: list[tuple[int, int, str]]) -> None:
        self.lines = lines
        self.pos = 0

    def peek(self) -> tuple[int, int, str] | None:
        if self.pos >= len(self.lines):
            return None
        return self.lines[self.pos]

    def advance(self) -> tuple[int, int, str]:
        item = self.lines[self.pos]
        self.pos += 1
        return item


def _skip_ws(text: str, idx: int) -> int:
    length = len(text)
    while idx < length and text[idx] == " ":
        idx += 1
    return idx


def _check_unsupported_value_prefix(text: str, lineno: int) -> None:
    if not text:
        return
    first = text[0]
    if first == "&":
        raise ManifestSyntaxError(f"line {lineno}: YAML anchors ('&') are not supported")
    if first == "*":
        raise ManifestSyntaxError(f"line {lineno}: YAML aliases ('*') are not supported")
    if first == "!":
        raise ManifestSyntaxError(f"line {lineno}: YAML tags ('!') are not supported")
    if first in ("|", ">"):
        raise ManifestSyntaxError(
            f"line {lineno}: YAML block scalars ('|', '>') are not supported"
        )


def _strip_comment_and_check_tabs(raw_line: str, lineno: int) -> str:
    in_single = False
    in_double = False
    i = 0
    length = len(raw_line)
    while i < length:
        ch = raw_line[i]
        if in_double:
            if ch == "\\":
                if i + 1 >= length:
                    raise ManifestSyntaxError(
                        f"line {lineno}: unterminated escape sequence in double-quoted string"
                    )
                i += 2
                continue
            if ch == '"':
                in_double = False
            i += 1
            continue
        if in_single:
            if ch == "'":
                if i + 1 < length and raw_line[i + 1] == "'":
                    i += 2
                    continue
                in_single = False
            i += 1
            continue
        if ch == "\t":
            raise ManifestSyntaxError(
                f"line {lineno}: tab character is not allowed; use spaces for indentation"
            )
        if ch == '"':
            in_double = True
            i += 1
            continue
        if ch == "'":
            in_single = True
            i += 1
            continue
        if ch == "#" and (i == 0 or raw_line[i - 1] == " "):
            return raw_line[:i]
        i += 1

    if in_double:
        raise ManifestSyntaxError(f"line {lineno}: unterminated double-quoted string")
    if in_single:
        raise ManifestSyntaxError(f"line {lineno}: unterminated single-quoted string")
    return raw_line


def _preprocess_yaml_lines(text: str) -> list[tuple[int, int, str]]:
    normalized = text.removeprefix("\ufeff").replace("\r\n", "\n").replace("\r", "\n")
    processed: list[tuple[int, int, str]] = []
    for lineno, raw_line in enumerate(normalized.split("\n"), start=1):
        no_comment = _strip_comment_and_check_tabs(raw_line, lineno)
        stripped_right = no_comment.rstrip(" ")
        if not stripped_right:
            continue
        indent = len(stripped_right) - len(stripped_right.lstrip(" "))
        content = stripped_right[indent:]
        if (
            content in ("---", "...")
            or content.startswith("--- ")
            or content.startswith("... ")
        ):
            raise ManifestSyntaxError(
                f"line {lineno}: multi-document markers ('---', '...') are not supported"
            )
        processed.append((lineno, indent, content))
    return processed


def _parse_double_quoted(text: str, idx: int, lineno: int) -> tuple[str, int]:
    i = idx + 1
    length = len(text)
    chars: list[str] = []
    while i < length:
        ch = text[i]
        if ch == '"':
            return "".join(chars), i + 1
        if ch == "\\":
            i += 1
            if i >= length:
                raise ManifestSyntaxError(
                    f"line {lineno}: unterminated escape sequence in double-quoted string"
                )
            esc = text[i]
            if esc == '"':
                chars.append('"')
            elif esc == "\\":
                chars.append("\\")
            elif esc == "n":
                chars.append("\n")
            elif esc == "t":
                chars.append("\t")
            else:
                raise ManifestSyntaxError(
                    f"line {lineno}: unsupported escape sequence '\\{esc}' in double-quoted string"
                )
            i += 1
            continue
        chars.append(ch)
        i += 1
    raise ManifestSyntaxError(f"line {lineno}: unterminated double-quoted string")


def _parse_single_quoted(text: str, idx: int, lineno: int) -> tuple[str, int]:
    i = idx + 1
    length = len(text)
    chars: list[str] = []
    while i < length:
        ch = text[i]
        if ch == "'":
            if i + 1 < length and text[i + 1] == "'":
                chars.append("'")
                i += 2
                continue
            return "".join(chars), i + 1
        chars.append(ch)
        i += 1
    raise ManifestSyntaxError(f"line {lineno}: unterminated single-quoted string")


def _parse_scalar(token: str, lineno: int) -> Any:
    if token == "true":
        return True
    if token == "false":
        return False
    if token in ("null", "~"):
        return None
    if _INT_RE.match(token):
        return int(token)
    if _FLOAT_RE.match(token):
        val = float(token)
        if not math.isfinite(val):
            raise ManifestSyntaxError(
                f"line {lineno}: non-finite float literal {token!r} is not supported"
            )
        return val
    return token


def _parse_flow_list(text: str, idx: int, lineno: int) -> tuple[list[Any], int]:
    i = _skip_ws(text, idx + 1)
    length = len(text)
    items: list[Any] = []
    if i < length and text[i] == "]":
        return items, i + 1
    while True:
        if i >= length:
            raise ManifestSyntaxError(f"line {lineno}: unclosed flow list '['")
        val, i = _parse_flow_value(text, i, lineno, stop_chars=",]")
        items.append(val)
        i = _skip_ws(text, i)
        if i >= length:
            raise ManifestSyntaxError(f"line {lineno}: unclosed flow list '['")
        ch = text[i]
        if ch == "]":
            return items, i + 1
        if ch == ",":
            i = _skip_ws(text, i + 1)
            if i >= length:
                raise ManifestSyntaxError(f"line {lineno}: unclosed flow list '['")
            if text[i] == "]":
                raise ManifestSyntaxError(f"line {lineno}: trailing comma in flow list")
            continue
        raise ManifestSyntaxError(
            f"line {lineno}: expected ',' or ']' in flow list, got {ch!r}"
        )


def _parse_flow_dict(text: str, idx: int, lineno: int) -> tuple[dict[str, Any], int]:
    i = _skip_ws(text, idx + 1)
    length = len(text)
    result: dict[str, Any] = {}
    if i < length and text[i] == "}":
        return result, i + 1
    while True:
        if i >= length:
            raise ManifestSyntaxError(f"line {lineno}: unclosed flow mapping '{{'")
        ch = text[i]
        if ch == '"':
            key, i = _parse_double_quoted(text, i, lineno)
        elif ch == "'":
            key, i = _parse_single_quoted(text, i, lineno)
        else:
            start = i
            while i < length and text[i] != ":":
                if text[i] in (",", "[", "]", "{", "}"):
                    raise ManifestSyntaxError(
                        f"line {lineno}: unexpected {text[i]!r} in flow mapping key"
                    )
                i += 1
            key = text[start:i].rstrip(" ")
            if not key:
                raise ManifestSyntaxError(
                    f"line {lineno}: missing key in flow mapping"
                )
            _check_unsupported_value_prefix(key, lineno)
            if key == "<<":
                raise ManifestSyntaxError(
                    f"line {lineno}: YAML merge key '<<' is not supported"
                )
        i = _skip_ws(text, i)
        if i >= length or text[i] != ":":
            raise ManifestSyntaxError(
                f"line {lineno}: expected ':' after flow mapping key {key!r}"
            )
        i = _skip_ws(text, i + 1)
        if i >= length:
            raise ManifestSyntaxError(f"line {lineno}: unclosed flow mapping '{{'")
        if text[i] in (",", "}"):
            raise ManifestSyntaxError(
                f"line {lineno}: missing value for flow mapping key {key!r}"
            )
        val, i = _parse_flow_value(text, i, lineno, stop_chars=",}")
        if key in result:
            raise ManifestSyntaxError(
                f"line {lineno}: duplicate mapping key {key!r}"
            )
        result[key] = val
        i = _skip_ws(text, i)
        if i >= length:
            raise ManifestSyntaxError(f"line {lineno}: unclosed flow mapping '{{'")
        ch = text[i]
        if ch == "}":
            return result, i + 1
        if ch == ",":
            i = _skip_ws(text, i + 1)
            if i >= length:
                raise ManifestSyntaxError(f"line {lineno}: unclosed flow mapping '{{'")
            if text[i] == "}":
                raise ManifestSyntaxError(
                    f"line {lineno}: trailing comma in flow mapping"
                )
            continue
        raise ManifestSyntaxError(
            f"line {lineno}: expected ',' or '}}' in flow mapping, got {ch!r}"
        )


def _parse_flow_value(
    text: str, idx: int, lineno: int, *, stop_chars: str
) -> tuple[Any, int]:
    i = _skip_ws(text, idx)
    length = len(text)
    if i >= length:
        raise ManifestSyntaxError(f"line {lineno}: expected value")
    ch = text[i]
    if ch == "[":
        return _parse_flow_list(text, i, lineno)
    if ch == "{":
        return _parse_flow_dict(text, i, lineno)
    if ch == '"':
        return _parse_double_quoted(text, i, lineno)
    if ch == "'":
        return _parse_single_quoted(text, i, lineno)
    start = i
    forbidden = "[]{}"
    while i < length and text[i] not in stop_chars:
        if text[i] in forbidden:
            raise ManifestSyntaxError(
                f"line {lineno}: unexpected {text[i]!r} in flow value"
            )
        i += 1
    token = text[start:i].rstrip(" ")
    if not token:
        raise ManifestSyntaxError(f"line {lineno}: expected value")
    _check_unsupported_value_prefix(token, lineno)
    return _parse_scalar(token, lineno), i


def _parse_inline_value(text: str, lineno: int) -> Any:
    _check_unsupported_value_prefix(text, lineno)
    if text[0] in ('"', "'", "[", "{"):
        value, end_idx = _parse_flow_value(text, 0, lineno, stop_chars="")
        end_idx = _skip_ws(text, end_idx)
        if end_idx != len(text):
            raise ManifestSyntaxError(
                f"line {lineno}: unexpected trailing content {text[end_idx:]!r}"
            )
        return value
    return _parse_scalar(text, lineno)


def _split_mapping_entry(text: str, lineno: int) -> tuple[str, str] | None:
    if text[0] in ("[", "{"):
        return None
    in_single = False
    in_double = False
    i = 0
    length = len(text)
    while i < length:
        ch = text[i]
        if in_double:
            if ch == "\\":
                i += 2
                continue
            if ch == '"':
                in_double = False
            i += 1
            continue
        if in_single:
            if ch == "'":
                if i + 1 < length and text[i + 1] == "'":
                    i += 2
                    continue
                in_single = False
            i += 1
            continue
        if ch == '"':
            in_double = True
            i += 1
            continue
        if ch == "'":
            in_single = True
            i += 1
            continue
        if ch == ":" and (i + 1 == length or text[i + 1] == " "):
            raw_key = text[:i].rstrip(" ")
            raw_val = text[i + 1 :].lstrip(" ")
            if not raw_key:
                raise ManifestSyntaxError(
                    f"line {lineno}: missing mapping key before ':'"
                )
            return raw_key, raw_val
        i += 1
    return None


def _parse_mapping_key(raw_key: str, lineno: int) -> str:
    if raw_key[0] == '"':
        key, end_idx = _parse_double_quoted(raw_key, 0, lineno)
        if _skip_ws(raw_key, end_idx) != len(raw_key):
            raise ManifestSyntaxError(
                f"line {lineno}: unexpected content after quoted mapping key {raw_key!r}"
            )
        return key
    if raw_key[0] == "'":
        key, end_idx = _parse_single_quoted(raw_key, 0, lineno)
        if _skip_ws(raw_key, end_idx) != len(raw_key):
            raise ManifestSyntaxError(
                f"line {lineno}: unexpected content after quoted mapping key {raw_key!r}"
            )
        return key
    _check_unsupported_value_prefix(raw_key, lineno)
    if raw_key == "<<":
        raise ManifestSyntaxError(
            f"line {lineno}: YAML merge key '<<' is not supported"
        )
    return raw_key


def _is_sequence_line(text: str) -> bool:
    return text == "-" or text.startswith("- ")


def _parse_mapping_value(
    stream: _LineStream, lineno: int, map_indent: int, raw_val: str
) -> Any:
    if raw_val:
        return _parse_inline_value(raw_val, lineno)
    nxt = stream.peek()
    if nxt is None:
        return None
    _, next_indent, next_text = nxt
    if next_indent > map_indent:
        return _parse_block_node(stream, next_indent)
    if next_indent == map_indent and _is_sequence_line(next_text):
        return _parse_block_sequence(stream, next_indent)
    return None


def _parse_block_mapping_into(
    stream: _LineStream, map_indent: int, mapping: dict[str, Any]
) -> dict[str, Any]:
    while True:
        nxt = stream.peek()
        if nxt is None:
            break
        lineno, indent, text = nxt
        if indent < map_indent:
            break
        if indent > map_indent:
            raise ManifestSyntaxError(
                f"line {lineno}: unexpected indentation (got {indent}, expected {map_indent})"
            )
        if _is_sequence_line(text):
            break
        entry = _split_mapping_entry(text, lineno)
        if entry is None:
            _check_unsupported_value_prefix(text, lineno)
            raise ManifestSyntaxError(
                f"line {lineno}: expected mapping entry 'key: value'"
            )
        stream.advance()
        raw_key, raw_val = entry
        key = _parse_mapping_key(raw_key, lineno)
        if key in mapping:
            raise ManifestSyntaxError(
                f"line {lineno}: duplicate mapping key {key!r}"
            )
        mapping[key] = _parse_mapping_value(stream, lineno, map_indent, raw_val)
    return mapping


def _parse_sequence_item_content(
    stream: _LineStream,
    lineno: int,
    seq_indent: int,
    content_indent: int,
    rest: str,
) -> Any:
    _check_unsupported_value_prefix(rest, lineno)
    if _is_sequence_line(rest):
        if rest == "-":
            nxt = stream.peek()
            if nxt is not None and nxt[1] > content_indent:
                first_item = _parse_block_node(stream, nxt[1])
            else:
                first_item = None
        else:
            after = rest[1:]
            spaces = len(after) - len(after.lstrip(" "))
            first_item = _parse_sequence_item_content(
                stream, lineno, content_indent, content_indent + 1 + spaces, after[spaces:]
            )
        return _parse_block_sequence_into(stream, content_indent, [first_item])
    entry = _split_mapping_entry(rest, lineno)
    if entry is not None:
        raw_key, raw_val = entry
        key = _parse_mapping_key(raw_key, lineno)
        val = _parse_mapping_value(stream, lineno, content_indent, raw_val)
        return _parse_block_mapping_into(stream, content_indent, {key: val})
    return _parse_inline_value(rest, lineno)


def _parse_block_sequence_into(
    stream: _LineStream, seq_indent: int, items: list[Any]
) -> list[Any]:
    while True:
        nxt = stream.peek()
        if nxt is None:
            break
        lineno, indent, text = nxt
        if indent < seq_indent:
            break
        if indent > seq_indent:
            raise ManifestSyntaxError(
                f"line {lineno}: unexpected indentation (got {indent}, expected {seq_indent})"
            )
        if not _is_sequence_line(text):
            break
        stream.advance()
        if text == "-":
            after_dash = stream.peek()
            if after_dash is not None and after_dash[1] > seq_indent:
                item = _parse_block_node(stream, after_dash[1])
            else:
                item = None
        else:
            after = text[1:]
            spaces = len(after) - len(after.lstrip(" "))
            item = _parse_sequence_item_content(
                stream, lineno, seq_indent, seq_indent + 1 + spaces, after[spaces:]
            )
        items.append(item)
    return items


def _parse_block_sequence(stream: _LineStream, seq_indent: int) -> list[Any]:
    return _parse_block_sequence_into(stream, seq_indent, [])


def _parse_block_node(stream: _LineStream, indent: int) -> Any:
    nxt = stream.peek()
    if nxt is None:
        return None
    lineno, _, text = nxt
    if _is_sequence_line(text):
        return _parse_block_sequence(stream, indent)
    entry = _split_mapping_entry(text, lineno)
    if entry is not None:
        return _parse_block_mapping_into(stream, indent, {})
    stream.advance()
    return _parse_inline_value(text, lineno)


def parse_yaml_subset(text: str) -> dict[str, Any]:
    """Parse a YAML-subset string into a Python dictionary.

    Rejects tabs, duplicate mapping keys, anchors/aliases, merge keys,
    multi-document markers, tags, and block scalars with line-numbered
    ManifestSyntaxError exceptions.
    """
    if not isinstance(text, str):
        raise ManifestSyntaxError("YAML manifest input must be a string.")
    lines = _preprocess_yaml_lines(text)
    if not lines:
        raise ManifestSyntaxError("line 1: empty YAML document; expected a mapping")
    stream = _LineStream(lines)
    lineno, first_indent, _ = lines[0]
    result = _parse_block_node(stream, first_indent)
    leftover = stream.peek()
    if leftover is not None:
        left_lineno, left_indent, _ = leftover
        raise ManifestSyntaxError(
            f"line {left_lineno}: unexpected indentation or trailing content (indent {left_indent})"
        )
    if not isinstance(result, dict):
        raise ManifestSyntaxError(
            f"line {lineno}: top-level YAML document must be a mapping"
        )
    return result


def _no_duplicate_keys_hook(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ManifestSyntaxError(f"Duplicate JSON object key: {key!r}")
        result[key] = value
    return result


def _reject_json_constant(token: str) -> Any:
    raise ManifestSyntaxError(
        f"Invalid JSON constant {token!r}; NaN and Infinity are not allowed"
    )


def _parse_json_manifest(text: str) -> Any:
    try:
        return json.loads(
            text,
            object_pairs_hook=_no_duplicate_keys_hook,
            parse_constant=_reject_json_constant,
        )
    except json.JSONDecodeError as exc:
        raise ManifestSyntaxError(
            f"line {exc.lineno}, column {exc.colno}: {exc.msg}"
        ) from exc


def _reject_unknown_keys(
    mapping: dict[str, Any], allowed: frozenset[str], context: str
) -> None:
    unknown = sorted(k for k in mapping if k not in allowed)
    if unknown:
        joined = ", ".join(repr(k) for k in unknown)
        raise ManifestValidationError(f"{context}: unknown key(s): {joined}")


def _validate_non_empty_str(value: object, context: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ManifestValidationError(f"{context}: must be a non-empty string")
    return value


def _validate_optional_non_empty_str(value: object, context: str) -> str | None:
    if value is None:
        return None
    return _validate_non_empty_str(value, context)


def _validate_positive_number(value: object, context: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ManifestValidationError(
            f"{context}: must be a positive number (bool is not allowed)"
        )
    numeric = float(value)
    if not math.isfinite(numeric) or numeric <= 0:
        raise ManifestValidationError(f"{context}: must be a finite number > 0")
    return numeric


def _validate_optional_positive_number(
    value: object, context: str
) -> float | None:
    if value is None:
        return None
    return _validate_positive_number(value, context)


def _validate_non_negative_int(value: object, context: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ManifestValidationError(
            f"{context}: must be a non-negative integer (bool is not allowed)"
        )
    if value < 0:
        raise ManifestValidationError(f"{context}: must be >= 0")
    return value


def _validate_matrix(
    raw_matrix: object, job_context: str
) -> dict[str, list[str | int | bool]]:
    if not isinstance(raw_matrix, dict):
        raise ManifestValidationError(f"{job_context}.matrix: must be a mapping")
    normalized: dict[str, list[str | int | bool]] = {}
    for axis, values in raw_matrix.items():
        axis_name = _validate_non_empty_str(axis, f"{job_context}.matrix axis")
        axis_ctx = f"{job_context}.matrix[{axis_name!r}]"
        if not isinstance(values, list) or not values:
            raise ManifestValidationError(f"{axis_ctx}: must be a non-empty list")
        norm_values: list[str | int | bool] = []
        seen: set[tuple[type, str | int | bool]] = set()
        for idx, item in enumerate(values):
            if not isinstance(item, (str, int, bool)):
                raise ManifestValidationError(
                    f"{axis_ctx}[{idx}]: must be a scalar (str, int, or bool)"
                )
            dedup_key = (type(item), item)
            if dedup_key in seen:
                raise ManifestValidationError(
                    f"{axis_ctx}[{idx}]: duplicate matrix value {item!r}"
                )
            seen.add(dedup_key)
            norm_values.append(item)
        normalized[axis_name] = norm_values
    return normalized


def _validate_step(raw_step: object, job_context: str, idx: int) -> dict[str, Any]:
    ctx = f"{job_context}.steps[{idx}]"
    if not isinstance(raw_step, dict):
        raise ManifestValidationError(f"{ctx}: must be a mapping")
    _reject_unknown_keys(raw_step, _ALLOWED_STEP_KEYS, ctx)
    if "id" not in raw_step:
        raise ManifestValidationError(f"{ctx}: missing required key 'id'")
    if "duration_seconds" not in raw_step:
        raise ManifestValidationError(
            f"{ctx}: missing required key 'duration_seconds'"
        )
    step_id = _validate_non_empty_str(raw_step["id"], f"{ctx}.id")
    if "name" in raw_step:
        step_name = _validate_non_empty_str(raw_step["name"], f"{ctx}.name")
    else:
        step_name = step_id
    duration_seconds = _validate_positive_number(
        raw_step["duration_seconds"], f"{ctx}.duration_seconds"
    )
    timeout_minutes = _validate_optional_positive_number(
        raw_step.get("timeout_minutes"), f"{ctx}.timeout_minutes"
    )
    cache_key = _validate_optional_non_empty_str(
        raw_step.get("cache_key"), f"{ctx}.cache_key"
    )
    retries = _validate_non_negative_int(
        raw_step["retries"] if "retries" in raw_step else 0, f"{ctx}.retries"
    )
    return {
        "id": step_id,
        "name": step_name,
        "duration_seconds": duration_seconds,
        "timeout_minutes": timeout_minutes,
        "cache_key": cache_key,
        "retries": retries,
    }


def validate_manifest(raw: object) -> dict[str, Any]:
    """Validate and normalize a parsed workflow manifest dictionary."""
    if not isinstance(raw, dict):
        raise ManifestValidationError("Manifest root must be a mapping/object.")
    _reject_unknown_keys(raw, _ALLOWED_TOP_KEYS, "manifest")
    if "name" not in raw:
        raise ManifestValidationError("manifest: missing required key 'name'")
    if "jobs" not in raw:
        raise ManifestValidationError("manifest: missing required key 'jobs'")

    name = _validate_non_empty_str(raw["name"], "manifest.name")
    raw_jobs = raw["jobs"]
    if not isinstance(raw_jobs, dict) or not raw_jobs:
        raise ManifestValidationError("manifest.jobs: must be a non-empty mapping")

    job_ids: set[str] = set()
    for raw_job_id in raw_jobs:
        job_ids.add(_validate_non_empty_str(raw_job_id, "manifest.jobs key"))

    normalized_jobs: dict[str, dict[str, Any]] = {}
    for job_id, raw_job in raw_jobs.items():
        job_ctx = f"manifest.jobs[{job_id!r}]"
        if not isinstance(raw_job, dict):
            raise ManifestValidationError(f"{job_ctx}: must be a mapping")
        _reject_unknown_keys(raw_job, _ALLOWED_JOB_KEYS, job_ctx)
        if "steps" not in raw_job:
            raise ManifestValidationError(f"{job_ctx}: missing required key 'steps'")

        raw_needs = raw_job["needs"] if "needs" in raw_job else []
        if not isinstance(raw_needs, list):
            raise ManifestValidationError(f"{job_ctx}.needs: must be a list")
        needs: list[str] = []
        seen_needs: set[str] = set()
        for idx, dep in enumerate(raw_needs):
            dep_id = _validate_non_empty_str(dep, f"{job_ctx}.needs[{idx}]")
            if dep_id in seen_needs:
                raise ManifestValidationError(
                    f"{job_ctx}.needs: duplicate dependency {dep_id!r}"
                )
            if dep_id not in job_ids:
                raise ManifestValidationError(
                    f"{job_ctx}.needs: unknown target job {dep_id!r}"
                )
            seen_needs.add(dep_id)
            needs.append(dep_id)

        timeout_minutes = _validate_optional_positive_number(
            raw_job.get("timeout_minutes"), f"{job_ctx}.timeout_minutes"
        )
        retries = _validate_non_negative_int(
            raw_job["retries"] if "retries" in raw_job else 0, f"{job_ctx}.retries"
        )
        cache_key = _validate_optional_non_empty_str(
            raw_job.get("cache_key"), f"{job_ctx}.cache_key"
        )
        matrix = _validate_matrix(
            raw_job["matrix"] if "matrix" in raw_job else {}, job_ctx
        )

        raw_steps = raw_job["steps"]
        if not isinstance(raw_steps, list) or not raw_steps:
            raise ManifestValidationError(
                f"{job_ctx}.steps: must be a non-empty list"
            )
        steps: list[dict[str, Any]] = []
        seen_step_ids: set[str] = set()
        for idx, raw_step in enumerate(raw_steps):
            step = _validate_step(raw_step, job_ctx, idx)
            if step["id"] in seen_step_ids:
                raise ManifestValidationError(
                    f"{job_ctx}.steps: duplicate step id {step['id']!r}"
                )
            seen_step_ids.add(step["id"])
            steps.append(step)

        normalized_jobs[job_id] = {
            "needs": needs,
            "timeout_minutes": timeout_minutes,
            "retries": retries,
            "cache_key": cache_key,
            "matrix": matrix,
            "steps": steps,
        }

    return {"name": name, "jobs": normalized_jobs}


def parse_manifest_text(text: str, fmt: str) -> dict[str, Any]:
    """Parse and validate a workflow manifest string in 'json' or 'yaml' format."""
    if not isinstance(text, str):
        raise ManifestSyntaxError("Manifest text must be a string.")
    if not isinstance(fmt, str):
        raise ManifestValidationError(
            f"Unsupported manifest format {fmt!r}; expected 'json' or 'yaml'."
        )
    normalized_fmt = fmt.strip().lower()
    if normalized_fmt == "json":
        raw = _parse_json_manifest(text)
    elif normalized_fmt == "yaml":
        raw = parse_yaml_subset(text)
    else:
        raise ManifestValidationError(
            f"Unsupported manifest format {fmt!r}; expected 'json' or 'yaml'."
        )
    return validate_manifest(raw)


def load_manifest(path: str | Path) -> dict[str, Any]:
    """Load, parse, and validate a local workflow manifest (.json, .yaml, .yml)."""
    file_path = Path(path)
    suffix = file_path.suffix.lower()
    if suffix == ".json":
        fmt = "json"
    elif suffix in (".yaml", ".yml"):
        fmt = "yaml"
    else:
        raise ManifestValidationError(
            f"Unsupported manifest extension {file_path.suffix!r} for {file_path}; "
            "expected .json, .yaml, or .yml"
        )
    try:
        text = file_path.read_text(encoding="utf-8")
    except UnicodeDecodeError as exc:
        raise ManifestSyntaxError(f"Invalid UTF-8 in manifest {file_path}: {exc}") from exc
    return parse_manifest_text(text, fmt)
