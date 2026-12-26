"""Fleet-portable value contract for the durable-JSON seam (cronstable._json).

A node on 1.2.77 or earlier uses orjson where it is installed, and orjson and
the stdlib disagree at the edges: orjson rewrites NaN and Infinity to ``null``
and rejects >64-bit ints and lone surrogates, while the stdlib writes and reads
all of them.  In a fleet that shares one store that is silent corruption or a
permanently unreadable record, so :func:`dumps_bytes` refuses to write such a
value and :func:`loads` refuses to read one.
"""

import json as stdlib_json
import re
from pathlib import Path

import pytest

from cronstable import _json


def test_the_package_never_imports_orjson():
    # An upgrade leaves behind the orjson that an earlier release's extra
    # installed, so an import that only runs where it is found is no guard.
    for path in Path(_json.__file__).parent.rglob("*.py"):
        text = path.read_text(encoding="utf-8")
        assert not re.search(r"\b(import|from) orjson\b", text), path


@pytest.mark.parametrize(
    "bad",
    [
        float("inf"),
        float("-inf"),
        float("nan"),
        {"value": float("inf")},
        [1, 2, float("nan")],
        2**64,  # one past the unsigned-64 max orjson accepts
        -(2**63) - 1,  # one below the signed-64 min
        {"n": 2**70},
        {"deep": {"deeper": [float("inf")]}},
        "\ud800",  # lone high surrogate: stdlib writes it, orjson never can
        "\udfff",  # lone low surrogate
        {"value": "a\ud800b"},
        {"\udc00key": 1},  # surrogate hiding in an object KEY
        [1, ["x", "\ud9ab"]],
    ],
)
def test_ensure_portable_rejects_unportable(bad):
    with pytest.raises(_json.UnsupportedValue):
        _json.ensure_portable(bad)
    with pytest.raises(_json.UnsupportedValue):
        _json.dumps_bytes(bad)


def test_ensure_portable_rejects_non_string_keys():
    with pytest.raises(_json.UnsupportedValue):
        _json.ensure_portable({1: "a"})


@pytest.mark.parametrize(
    "ok",
    [
        None,
        True,
        False,
        0,
        -(2**63),  # signed-64 min boundary is portable
        2**63,  # within unsigned-64: orjson accepts it
        2**64 - 1,  # unsigned-64 max boundary is portable
        1.5,
        -3.25,
        "a string",
        "café \U0001f600",  # well-formed non-ASCII incl. an astral pair
        {"k": [1, "two", 3.0, None, True]},
        {"nested": {"a": 1, "b": [False, "x"]}},
        [],
        {},
    ],
)
def test_portable_values_round_trip(ok):
    _json.ensure_portable(ok)  # no raise
    encoded = _json.dumps_bytes(ok)
    assert _json.loads(encoded) == ok
    assert _json.loads(encoded.decode("utf-8")) == ok
    # and any other JSON parser reads the bytes as the same value
    assert stdlib_json.loads(encoded) == ok


def test_bool_is_not_treated_as_out_of_range_int():
    # bool is an int subclass; ensure_portable must not trip on True/False.
    _json.ensure_portable({"flag": True, "other": False})
    assert _json.loads(_json.dumps_bytes({"flag": True})) == {"flag": True}


class _StrSubclass(str):
    pass


class _IntSubclass(int):
    pass


class _FloatSubclass(float):
    pass


class _DictSubclass(dict):
    pass


@pytest.mark.parametrize(
    "value",
    [
        None,
        True,
        False,
        0,
        7,
        2**64 - 1,
        2**64,  # one past the window: must be rejected wherever it sits
        -(2**63) - 1,
        1.5,
        float("nan"),
        float("inf"),
        "",
        "ascii",
        "café",
        "\ud800",  # lone surrogate: rejected wherever it sits
        _StrSubclass("café"),
        _StrSubclass("\ud800"),  # a str SUBCLASS must not be waved through
        _IntSubclass(3),
        _IntSubclass(2**70),
        _FloatSubclass(1.5),
        _FloatSubclass("nan"),
        [1, "x"],
        {"k": float("nan")},
    ],
)
def test_gate_verdict_is_the_same_at_every_position(value):
    # The walk fast-paths the leaf classes it provably always accepts
    # INSIDE its container loops, which is a second place a verdict could
    # be decided.  A value must therefore get the identical accept/reject
    # bare, as a dict value and as a list element -- otherwise the fast path
    # has drifted from the rule set it is only allowed to short-circuit.
    def verdict(obj):
        try:
            _json.ensure_portable(obj)
        except _json.UnsupportedValue:
            return "reject"
        return "accept"

    bare = verdict(value)
    assert verdict({"a": value}) == bare
    assert verdict([value]) == bare
    assert verdict((value,)) == bare
    assert verdict({"a": {"b": [value]}}) == bare


def test_dumps_bytes_is_compact_utf8():
    assert _json.dumps_bytes({"b": [1, "é"], "a": None}) == (
        '{"b":[1,"é"],"a":null}'.encode()
    )
    assert _json.dumps_bytes({"b": 1, "a": 2}, sort_keys=True) == (
        b'{"a":2,"b":1}'
    )


@pytest.mark.parametrize("bad", [float("nan"), [float("inf")], "\ud800"])
def test_trusted_skips_the_walk_and_the_encoder_still_refuses(bad):
    assert _json.dumps_bytes(2**70, trusted=True) == str(2**70).encode()
    with pytest.raises(_json.UnsupportedValue):
        _json.dumps_bytes(bad, trusted=True)


def test_a_cycle_is_refused():
    cycle = []
    cycle.append(cycle)
    for trusted in (False, True):
        with pytest.raises(_json.UnsupportedValue):
            _json.dumps_bytes(cycle, trusted=trusted)


def test_an_unserializable_type_keeps_its_type_error():
    for trusted in (False, True):
        with pytest.raises(TypeError):
            _json.dumps_bytes({"s": {1, 2, 3}}, trusted=trusted)


def test_response_bytes_degrades_what_json_cannot_carry():
    assert _json.response_bytes({"v": "é"}) == '{"v":"é"}'.encode()
    # browsers reject a NaN or Infinity token, so neither may reach a body
    assert _json.response_bytes([float("nan"), -float("inf"), 1.5]) == (
        b"[null,null,1.5]"
    )
    assert _json.response_bytes({"v": "\ud800"}) == b'{"v":"\\ud800"}'
    assert _json.response_bytes({"v": {1}, "n": 2**70}) == (
        b'{"v":"{1}","n":%d}' % 2**70
    )


def test_deepcopy_json_is_a_distinct_equal_tree():
    original = {"a": [1, {"b": 2}], "c": {"d": (3, [4])}, "e": None}
    copy = _json.deepcopy_json(original)
    # as a JSON round trip does, it turns a tuple into a list
    assert copy == {"a": [1, {"b": 2}], "c": {"d": [3, [4]]}, "e": None}
    copy["a"][1]["b"] = 99
    copy["c"]["d"][1].append(5)
    assert original == {"a": [1, {"b": 2}], "c": {"d": (3, [4])}, "e": None}


# ---------------------------------------------------------------------------
# fuzzing findings: the depth bound, and out-of-window integer LITERALS
# ---------------------------------------------------------------------------


def _nested_list(depth):
    root = current = []
    for _ in range(depth - 1):
        child = []
        current.append(child)
        current = child
    return root


def test_depth_bound_is_never_a_recursion_error():
    # orjson's encoder hard-fails at depth 256 while its parser reads to
    # 1024, so without the bound a node could persist a document that an
    # orjson node could READ but never WRITE BACK -- wedging every
    # read-modify-write path.
    ok = _nested_list(_json.MAX_DEPTH)
    _json.ensure_portable(ok)
    assert _json.loads(_json.dumps_bytes(ok)) == ok
    for too_deep in (
        _nested_list(_json.MAX_DEPTH + 1),
        _nested_list(255),
        _nested_list(100_000),  # far beyond the interpreter stack
    ):
        with pytest.raises(_json.UnsupportedValue):
            _json.ensure_portable(too_deep)
        with pytest.raises(_json.UnsupportedValue):
            _json.dumps_bytes(too_deep)
    # dict nesting counts too
    deep_dict = tip = {}
    for _ in range(_json.MAX_DEPTH):
        tip["k"] = {}
        tip = tip["k"]
    with pytest.raises(_json.UnsupportedValue):
        _json.ensure_portable(deep_dict)


@pytest.mark.parametrize("depth", [1000, 100_000])
def test_a_deep_body_is_unsupported_not_a_recursion_error(depth):
    # The parser's own limit depends on the interpreter, so either step can
    # refuse the body.  dagrun's fan-out guard catches UnsupportedValue only,
    # so a RecursionError would crash the whole run advance.
    with pytest.raises(_json.UnsupportedValue):
        _json.ensure_portable(_json.loads(b"[" * depth + b"]" * depth))


def _nested_chain(depth, ctors):
    """A ``depth``-deep container chain, ``ctors`` cycling outermost-first."""
    obj = 1
    for level in reversed(range(depth)):
        obj = ctors[level % len(ctors)](obj)
    return obj


@pytest.mark.parametrize(
    "ctors",
    [
        (lambda x: {"k": x},),
        (lambda x: [x],),
        (lambda x: {"k": x}, lambda x: [x]),  # a list sits at the bound
        (lambda x: [x], lambda x: {"k": x}),  # a dict sits at the bound
        (lambda x: (x,),),  # tuples take the dispatch's own arm
        (lambda x: _DictSubclass(k=x),),  # a subclass takes it too
    ],
)
def test_depth_bound_holds_in_every_container_arm(ctors):
    # The gate checks the depth counter in several places.  A chain with
    # each kind of container at the bound must be refused, and one level
    # shorter accepted.
    ok = _nested_chain(_json.MAX_DEPTH, ctors)
    too_deep = _nested_chain(_json.MAX_DEPTH + 1, ctors)
    for gate in (_json.ensure_portable, _json.dumps_bytes):
        gate(ok)
        with pytest.raises(_json.UnsupportedValue):
            gate(too_deep)


@pytest.mark.parametrize(
    "text",
    [
        "[18446744073709551616]",  # 2**64, one past the unsigned max
        '{"v": -9223372036854775809}',  # one below the signed min
        "[99999999999999999999999999]",
        "[NaN]",
        '{"v": -Infinity}',
        "1e999",  # overflows to infinity
        "[-1" + "0" * 400 + ".5]",
        '"\\ud800"',
        '{"\\uDC00key": 1}',
        '["\\ude00\\ud83d"]',  # a pair in the wrong order
    ],
)
def test_loads_refuses_text_outside_the_contract(text):
    # An orjson node refuses these too, so every node of a fleet reaches one
    # verdict on the same bytes.
    for data in (text, text.encode()):
        with pytest.raises(_json.UnsupportedValue):
            _json.loads(data)


@pytest.mark.parametrize(
    "text, value",
    [
        # boundary and near-boundary literals parse EXACTLY
        ("[9223372036854775807]", [2**63 - 1]),
        ("[-9223372036854775808]", [-(2**63)]),
        ("[18446744073709551615]", [2**64 - 1]),
        ('{"t": 1752900000000000000}', {"t": 1752900000000000000}),
        # 19+ digit runs inside strings or float literals are not integer
        # literals: the prescan trips, the integer hook must not reject
        (
            '{"id": "12345678901234567890123"}',
            {"id": "12345678901234567890123"},
        ),
        ("[1234567890123456789.5]", [1234567890123456789.5]),
        ("[1.7976931348623157e308, 1e-999]", [1.7976931348623157e308, 0.0]),
        ('["NaN", "1e999"]', ["NaN", "1e999"]),
        # escapes that spell well-formed text, one of them in the block just
        # below the surrogates
        ('"\\ud83d\\ude00 \\uD7FF"', "\U0001f600 \ud7ff"),
        ('"\\\\ud800"', "\\ud800"),  # an escaped backslash, then plain text
    ],
)
def test_loads_reads_near_misses_exactly(text, value):
    assert _json.loads(text) == value
    assert _json.loads(text.encode()) == value


def test_loads_rejects_non_utf8_bytes():
    # CPython's json sniffs a bytes payload's encoding, so it would accept a
    # UTF-8 BOM (PowerShell Set-Content's default) and UTF-16 (Out-File's).
    # orjson refuses both, and so must every node.
    for blob in (
        b"\xef\xbb\xbf[1,2]",  # UTF-8 BOM
        "[1,2]".encode("utf-16"),  # BOM + UTF-16-LE
        "[1,2]".encode("utf-32"),
        b'"\xed\xa0\x80"',  # a lone surrogate, encoded raw
    ):
        with pytest.raises(ValueError):
            _json.loads(blob)
    with pytest.raises(ValueError):
        _json.loads('"\ud800"')
    assert _json.loads('{"k": "café"}'.encode()) == {"k": "café"}
