"""JSON for the data cronstable stores, sends to peers, and serves.

The standard library does the parsing and encoding, so JSON from a job, a
peer, or an HTTP client never reaches a third-party native parser.  orjson
isn't an option, even as an optional extra: four of its published
vulnerabilities, heap overflows among them, have no fixed release as of
3.13.0.

These helpers add the portable-value contract: what one node writes, every
node reads back unchanged.  A fleet can include a node on 1.2.77 or
earlier, which uses orjson where it is installed, so the contract holds to
the values that both parsers agree on.

:func:`dumps_bytes` writes non-ASCII characters as UTF-8.  When exact bytes
determine a hash, content address, or cross-node comparison, use the
standard library's ``json`` module directly, as :mod:`cronstable.fingerprint`
and the peer ETags in :mod:`cronstable.cluster` do.
"""

import json as _stdlib
import math
import re
from collections.abc import Iterable
from typing import Any, NoReturn

# The integers of the portable-value contract.  orjson refuses a wider one,
# writes a non-finite float as ``null``, and refuses to parse ``NaN``,
# ``Infinity``, or the escape of a lone surrogate.  A record that holds such
# a value is one that some node misreads or can't read, which wedges a cursor
# or loses a watermark, so :func:`dumps_bytes` refuses it on every node.
_INT_MIN = -(2**63)
_INT_MAX = 2**64 - 1

# Lone surrogates have no UTF-8 form.  They come from OS data decoded with
# surrogateescape, such as argv, and from ``\ud800`` escapes in JSON text.
_SURROGATES = re.compile("[\ud800-\udfff]")

# The nesting bound, enforced by an explicit counter.  orjson's encoder stops
# at depth 256 and its parser at 1024, so a node that uses it could read a
# deeper document and never write it back, which wedges every
# read-modify-write.  128 stays under 256 with the store's own wrapper layers
# added, and far above any real document.  Counting also turns a deeply
# nested 2 KB body into an UnsupportedValue instead of a RecursionError.
MAX_DEPTH = 128

# orjson narrows an integer literal outside the window to a lossy float in
# silence, so two nodes could read different values from the same bytes.
# :func:`loads` refuses such a literal on every node.  The shortest one,
# ``-(2**63) - 1``, has 19 digits, so only text with 19 digits in a row needs
# the integer hook, which costs a call per integer.  A run inside a string or
# a float costs those calls and never a refusal.  Mapping every digit to ``0``
# and every other byte to a space finds a run in two memcpy-speed C loops,
# more than ten times faster than a regex.
_DIGIT_RUN_TR = bytes.maketrans(
    bytes(range(256)),
    bytes((0x30 if 0x30 <= c <= 0x39 else 0x20) for c in range(256)),
)
_RUN19 = b"0" * 19

_NONE_TYPE = type(None)

#: The classes that :func:`deepcopy_json` shares instead of copying.
_LEAVES = frozenset({str, int, float, bool, _NONE_TYPE})


class UnsupportedValue(ValueError):
    """A value outside the portable-value contract.

    Raised by :func:`ensure_portable` and :func:`dumps_bytes` for a
    non-finite float, an integer outside the 64-bit window, a string or key
    with a lone surrogate, a non-string key, and nesting deeper than
    :data:`MAX_DEPTH`.  :func:`loads` raises it for text that spells one of
    the first three, or that nests too deep to parse.

    ``message`` is the sentence that names the offending value.  A handler
    that returns the reason to a caller reads this field.
    """

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message


def _checked_parse_int(text: str) -> int:
    value = int(text)
    if value < _INT_MIN or value > _INT_MAX:
        raise _wide_int_error(value)
    return value


def _checked_parse_float(text: str) -> float:
    value = float(text)
    if not math.isfinite(value):
        raise _nonfinite_error(value)
    return value


def _refuse_constant(token: str) -> NoReturn:
    raise _nonfinite_error(float(token))


def _wide_int_error(value: int) -> "UnsupportedValue":
    return UnsupportedValue(
        "integer {} is outside the portable signed/unsigned 64-bit "
        "range [{}, {}]".format(value, _INT_MIN, _INT_MAX)
    )


def _surrogate_error(found: str) -> "UnsupportedValue":
    return UnsupportedValue(
        "string containing lone surrogate {!r} is not portable across the "
        "fleet".format(found)
    )


def _depth_error(depth: int) -> "UnsupportedValue":
    return UnsupportedValue(
        "nesting depth exceeds the portable bound of {}".format(MAX_DEPTH)
    )


def _nonfinite_error(value: float) -> "UnsupportedValue":
    return UnsupportedValue(
        "non-finite float {!r} is not portable across the fleet".format(value)
    )


def ensure_portable(obj: Any, _depth: int = 0) -> None:
    """Raise :class:`UnsupportedValue` if ``obj`` is not fleet-portable JSON.

    :func:`dumps_bytes` runs this walk for every value that a caller does
    not vouch for.  A boundary that wants the check without serializing, to
    translate the failure into its own error type, calls it directly.
    """
    if isinstance(obj, bool):
        return  # a bool is an int subclass but always in range and portable
    if isinstance(obj, float):
        if not math.isfinite(obj):
            raise _nonfinite_error(obj)
    elif isinstance(obj, int):
        if obj < _INT_MIN or obj > _INT_MAX:
            raise _wide_int_error(obj)
    elif isinstance(obj, str):
        # ``isascii`` is an O(1) flag read on CPython, and a lone surrogate
        # is never ASCII, so the scan below can only matter for a non-ASCII
        # string.  This walk visits every string node in the document; the
        # unconditional regex was a third of the gate's cost.
        if not obj.isascii():
            match = _SURROGATES.search(obj)
            if match is not None:
                raise _surrogate_error(match.group())
    elif isinstance(obj, dict):
        if _depth >= MAX_DEPTH:
            raise _depth_error(_depth)
        _portable_items(obj, _depth + 1)
    elif isinstance(obj, (list, tuple)):
        if _depth >= MAX_DEPTH:
            raise _depth_error(_depth)
        _portable_values(obj, _depth + 1)


def _portable_items(obj: Any, _depth: int) -> None:
    """:func:`ensure_portable`'s dict branch: each key, then its value.

    The per-value leaf test is one-sided: it clears only a value that is
    definitely portable (an ASCII str, an in-window int, a finite float,
    a bool, None) and sends anything else to :func:`ensure_portable`, so
    every verdict and message comes from that one dispatch.  An exact
    ``dict`` or ``list`` takes the dispatch's container arm inlined
    (refused at :data:`MAX_DEPTH`, recursed at ``_depth + 1``, the same
    error); a tuple or a subclass goes through the dispatch.  The arms
    are spelled out here and in :func:`_portable_values` because a call
    per value is the cost being avoided.
    """
    for key, value in obj.items():
        if not isinstance(key, str):
            raise UnsupportedValue(
                "non-string object key {!r} is not portable across the "
                "fleet".format(key)
            )
        # The str branch of the dispatch, inlined: a proven-str can reach
        # nothing else (no depth guard applies to it), and recursing per KEY
        # as well as per value doubled the node count of the whole walk.
        if not key.isascii():
            match = _SURROGATES.search(key)
            if match is not None:
                raise _surrogate_error(match.group())
        cls = value.__class__
        if cls is str:
            if not value.isascii():
                ensure_portable(value, _depth)
        elif cls is int:
            if value < _INT_MIN or value > _INT_MAX:
                ensure_portable(value, _depth)
        elif cls is float:
            if not math.isfinite(value):
                ensure_portable(value, _depth)
        elif cls is dict:
            if _depth >= MAX_DEPTH:
                raise _depth_error(_depth)
            _portable_items(value, _depth + 1)
        elif cls is list:
            if _depth >= MAX_DEPTH:
                raise _depth_error(_depth)
            _portable_values(value, _depth + 1)
        elif cls is not bool and cls is not _NONE_TYPE:
            ensure_portable(value, _depth)


def _portable_values(values: Iterable[Any], _depth: int) -> None:
    """:func:`ensure_portable`'s list/tuple branch.

    Same one-sided leaf test and inlined container arms as
    :func:`_portable_items`; see its docstring.
    """
    for value in values:
        cls = value.__class__
        if cls is str:
            if not value.isascii():
                ensure_portable(value, _depth)
        elif cls is int:
            if value < _INT_MIN or value > _INT_MAX:
                ensure_portable(value, _depth)
        elif cls is float:
            if not math.isfinite(value):
                ensure_portable(value, _depth)
        elif cls is dict:
            if _depth >= MAX_DEPTH:
                raise _depth_error(_depth)
            _portable_items(value, _depth + 1)
        elif cls is list:
            if _depth >= MAX_DEPTH:
                raise _depth_error(_depth)
            _portable_values(value, _depth + 1)
        elif cls is not bool and cls is not _NONE_TYPE:
            ensure_portable(value, _depth)


_DECODER = _stdlib.JSONDecoder(
    parse_float=_checked_parse_float, parse_constant=_refuse_constant
)
_WIDE_INT_DECODER = _stdlib.JSONDecoder(
    parse_float=_checked_parse_float,
    parse_int=_checked_parse_int,
    parse_constant=_refuse_constant,
)
# The cycle check is off.  It costs a tenth of an encode, and a cycle ends in
# the depth bound of :func:`ensure_portable` or in the encoder's
# RecursionError.
_ENCODER = _stdlib.JSONEncoder(
    ensure_ascii=False,
    check_circular=False,
    allow_nan=False,
    separators=(",", ":"),
)
_SORTED_ENCODER = _stdlib.JSONEncoder(
    ensure_ascii=False,
    check_circular=False,
    allow_nan=False,
    separators=(",", ":"),
    sort_keys=True,
)


def dumps_bytes(
    obj: Any, *, sort_keys: bool = False, trusted: bool = False
) -> bytes:
    """Serialize ``obj`` to compact UTF-8 JSON bytes.

    ``trusted`` skips the portability walk for a payload that the daemon
    built out of values it computed (a lease record written every few
    seconds is the motivating case): the caller vouches that it holds no
    out-of-window integer, no non-string key, and no nesting deeper than
    :data:`MAX_DEPTH`, the violations that the encoder doesn't refuse by
    itself.  Never pass it for a stored value that embeds job-supplied or
    store-read data.
    """
    if not trusted:
        ensure_portable(obj)
    encoder = _SORTED_ENCODER if sort_keys else _ENCODER
    try:
        return encoder.encode(obj).encode("utf-8")
    except (RecursionError, TypeError, ValueError):
        # Name a portability violation.  An object of a type that JSON has
        # no form for keeps the encoder's TypeError.
        ensure_portable(obj)
        raise


def response_bytes(payload: Any) -> bytes:
    """Serialize a response body, values outside the contract included.

    A response is transient, never a durable record, so a value outside the
    contract must not fail the request.  A non-finite float becomes ``null``,
    a lone surrogate its escape, and an object that JSON has no form for its
    ``str()``.
    """
    try:
        return dumps_bytes(payload, trusted=True)
    except (TypeError, ValueError):
        text = _stdlib.dumps(payload, default=str)
        finite = _stdlib.loads(text, parse_constant=lambda _token: None)
        return _stdlib.dumps(finite, separators=(",", ":")).encode("utf-8")


def loads(data: bytes | str) -> Any:
    """Parse JSON from UTF-8 ``bytes`` or from ``str``.

    Every number in the result is a finite float or an integer in the 64-bit
    window, and every string has a UTF-8 form.  Text that spells anything
    else raises :class:`UnsupportedValue`, and so does nesting too deep for
    the interpreter.  Invalid JSON, an integer literal longer than ``int()``
    takes, and input with no UTF-8 form raise another ``ValueError``.  Bytes
    decode as strict UTF-8, because the stdlib's own guess would accept a
    byte order mark, UTF-16, and UTF-32, which orjson refuses.
    """
    if isinstance(data, str):
        text, raw = data, data.encode("utf-8")
    else:
        text, raw = data.decode("utf-8"), data
    wide = _RUN19 in raw.translate(_DIGIT_RUN_TR)
    try:
        value = (_WIDE_INT_DECODER if wide else _DECODER).decode(text)
    except RecursionError:
        raise UnsupportedValue("nesting is too deep to parse") from None
    if "\\" in text and ("\\ud" in text or "\\uD" in text):
        # Only an escape can spell a lone surrogate here, and an escaped
        # pair decodes to one character.  The encoder refuses a lone one.
        dumps_bytes(value, trusted=True)
    return value


def deepcopy_json(obj: Any) -> Any:
    """Deep-copy a JSON-shaped value, such as one from :func:`loads`.

    The copy shares the immutable leaves, which makes it several times
    faster than ``copy.deepcopy`` and than a serialize-and-parse round trip.
    """
    if isinstance(obj, dict):
        return {
            key: value if value.__class__ in _LEAVES else deepcopy_json(value)
            for key, value in obj.items()
        }
    if isinstance(obj, (list, tuple)):
        return [
            value if value.__class__ in _LEAVES else deepcopy_json(value)
            for value in obj
        ]
    return obj
