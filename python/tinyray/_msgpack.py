"""MessagePack application values for native method RPC.

Rust frames and correlates these bytes but never deserializes them. Python
owns standard dataclass serialization and annotation conversion.
"""

from __future__ import annotations

import sys
import typing
from dataclasses import fields, is_dataclass
from functools import lru_cache
from typing import Any

import msgspec

_EXT_BIG_INT = 121
_EXT_BIG_DICT = 122
_EXT_BIG_SET = 123
_EXT_TUPLE_KEY = 125
_EXT_FROZENSET_KEY = 126

_PYDANTIC_ERROR = (
    "Pydantic models are unsupported in tinyray 0.18; use a standard "
    "dataclass, NamedTuple, TypedDict, or another MessagePack-compatible type"
)


def _decode_ext(code: int, data: memoryview) -> Any:
    raw = bytes(data)
    if code == _EXT_BIG_INT:
        return int(raw.decode("ascii"))
    if code == _EXT_BIG_DICT:
        pairs = msgspec.msgpack.decode(raw)
        return {_decoder.decode(key): _decoder.decode(value) for key, value in pairs}
    if code == _EXT_BIG_SET:
        return {_decoder.decode(item) for item in msgspec.msgpack.decode(raw)}
    if code == _EXT_TUPLE_KEY:
        return tuple(_decoder.decode(raw))
    if code == _EXT_FROZENSET_KEY:
        return frozenset(_decoder.decode(raw))
    return msgspec.msgpack.Ext(code, raw)


_decoder = msgspec.msgpack.Decoder(ext_hook=_decode_ext)


def _is_pydantic_type(value: Any) -> bool:
    return isinstance(value, type) and (
        hasattr(value, "__pydantic_validator__")
        or hasattr(value, "__pydantic_core_schema__")
        or hasattr(value, "__pydantic_model__")
        or hasattr(value, "model_fields")
        and hasattr(value, "model_validate")
        or any(base.__module__.startswith("pydantic.") for base in value.__mro__)
    )


def _reject_pydantic_values(value: Any) -> None:
    if "pydantic" not in sys.modules:
        return
    pending = [value]
    seen: set[int] = set()
    while pending:
        value = pending.pop()
        kind = type(value)
        if _is_pydantic_type(kind):
            raise TypeError(_PYDANTIC_ERROR)
        if kind not in (list, tuple, set, frozenset, dict) and not (
            is_dataclass(value) and not isinstance(value, type)
        ):
            continue
        marker = id(value)
        if marker in seen:
            continue
        seen.add(marker)
        if kind is dict:
            pending.extend(value.keys())
            pending.extend(value.values())
        elif kind in (list, tuple, set, frozenset):
            pending.extend(value)
        else:
            pending.extend(getattr(value, field.name) for field in fields(value))


def _contains_pydantic_type(value: Any, seen: set[int]) -> bool:
    marker = id(value)
    if marker in seen:
        return False
    seen.add(marker)
    if _is_pydantic_type(value):
        return True
    if any(_contains_pydantic_type(arg, seen) for arg in typing.get_args(value)):
        return True
    if not isinstance(value, type) or not is_dataclass(value):
        return False
    try:
        annotations = typing.get_type_hints(value)
    except (NameError, TypeError):
        annotations = getattr(value, "__annotations__", {})
    return any(_contains_pydantic_type(field, seen) for field in annotations.values())


@lru_cache(maxsize=256)
def _uses_pydantic_type(value: Any) -> bool:
    return _contains_pydantic_type(value, set())


def _reject_pydantic_type(value: Any) -> None:
    if _uses_pydantic_type(value):
        raise TypeError(_PYDANTIC_ERROR)


def _contains_dataclass(value: Any, seen: set[int]) -> bool:
    marker = id(value)
    if marker in seen:
        return False
    seen.add(marker)
    if _is_pydantic_type(value):
        return False
    if isinstance(value, type) and is_dataclass(value):
        return True
    if any(_contains_dataclass(arg, seen) for arg in typing.get_args(value)):
        return True
    if not isinstance(value, type) or not getattr(value, "__annotations__", None):
        return False
    try:
        annotations = typing.get_type_hints(value)
    except (NameError, TypeError):
        annotations = value.__annotations__
    return any(_contains_dataclass(field, seen) for field in annotations.values())


@lru_cache(maxsize=256)
def is_model_type(value: Any) -> bool:
    return _contains_dataclass(value, set())


def _encoded_item(value: Any) -> bytes:
    return _encoder.encode(value)


def _prepare_hashable(value: Any, active: set[int]) -> Any:
    kind = type(value)
    if kind not in (tuple, frozenset):
        return _prepare_bigints(value, active)
    marker = id(value)
    if marker in active:
        raise ValueError("recursive values cannot be sent as MessagePack")
    active.add(marker)
    try:
        items = [_prepare_hashable(item, active) for item in value]
        code = _EXT_TUPLE_KEY if kind is tuple else _EXT_FROZENSET_KEY
        return msgspec.msgpack.Ext(code, _encoder.encode(items))
    finally:
        active.remove(marker)


def _big_dict(value: dict[Any, Any], active: set[int]) -> msgspec.msgpack.Ext:
    pairs = [
        (
            _encoded_item(_prepare_hashable(key, active)),
            _encoded_item(_prepare_bigints(item, active)),
        )
        for key, item in value.items()
    ]
    return msgspec.msgpack.Ext(_EXT_BIG_DICT, msgspec.msgpack.encode(pairs))


def _big_set(value: set[Any] | frozenset[Any], active: set[int]) -> msgspec.msgpack.Ext:
    items = [_encoded_item(_prepare_hashable(item, active)) for item in value]
    return msgspec.msgpack.Ext(_EXT_BIG_SET, msgspec.msgpack.encode(items))


def _prepare_bigints(value: Any, active: set[int]) -> Any:
    if type(value) is int and not -(1 << 63) <= value < (1 << 64):
        return msgspec.msgpack.Ext(_EXT_BIG_INT, str(value).encode("ascii"))
    kind = type(value)
    if isinstance(value, tuple) and hasattr(kind, "_fields"):
        kind = tuple
    if kind not in (list, tuple, set, frozenset, dict) and not (
        is_dataclass(value) and not isinstance(value, type)
    ):
        return value
    marker = id(value)
    if marker in active:
        raise ValueError("recursive values cannot be sent as MessagePack")
    active.add(marker)
    try:
        if kind is dict:
            converted = [
                (_prepare_bigints(key, active), _prepare_bigints(item, active))
                for key, item in value.items()
            ]
            try:
                return dict(converted)
            except TypeError:
                return _big_dict(value, active)
        if kind in (set, frozenset):
            converted = [_prepare_bigints(item, active) for item in value]
            try:
                return kind(converted)
            except TypeError:
                return _big_set(value, active)
        if kind is list:
            return [_prepare_bigints(item, active) for item in value]
        if kind is tuple:
            return tuple(_prepare_bigints(item, active) for item in value)
        return {
            field.name: _prepare_bigints(getattr(value, field.name), active)
            for field in fields(value)
        }
    finally:
        active.remove(marker)


def _enc_hook(value: Any) -> Any:
    if _is_pydantic_type(type(value)):
        raise TypeError(_PYDANTIC_ERROR)
    raise TypeError(f"Encoding objects of type {type(value).__name__} is unsupported")


_encoder = msgspec.msgpack.Encoder(enc_hook=_enc_hook)


def dumps(value: Any) -> bytes:
    """Encode one application value with native MessagePack semantics."""
    _reject_pydantic_values(value)
    try:
        return _encoder.encode(value)
    except OverflowError:
        return _encoder.encode(_prepare_bigints(value, set()))


def loads(raw: Any) -> Any:
    """Decode one complete application value."""
    return _decoder.decode(raw)


def convert(value: Any, want: Any) -> Any:
    """Restore an already-decoded MessagePack value as ``want``."""
    _reject_pydantic_type(want)
    return msgspec.convert(value, want, strict=False)


def validate_type(want: Any) -> None:
    """Reject model types that are not part of the supported RPC type surface."""
    _reject_pydantic_type(want)


@lru_cache(maxsize=128)
def _typed_decoder(want: Any) -> msgspec.msgpack.Decoder:
    return msgspec.msgpack.Decoder(want, strict=False, ext_hook=_decode_ext)


def convert_msgpack(raw: Any, want: Any) -> Any:
    """Restore directly from one MessagePack value, avoiding an untyped graph."""
    _reject_pydantic_type(want)
    try:
        return _typed_decoder(want).decode(raw)
    except msgspec.ValidationError:
        # Custom extensions for arbitrary-size integers and hashable composite
        # keys are materialized by ext_hook before ordinary conversion.
        return convert(loads(raw), want)
