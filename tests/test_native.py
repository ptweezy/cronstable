"""The Rust ports in cronstable._native match the functions they replace.

``native/build.py`` builds the optional module. When it is importable,
cronstable._json and cronstable.tui swap in its ports as they load. Each
test loads two fresh copies of a module, one with the ports and one under
``CRONSTABLE_NATIVE=0``, and runs both on boundary values and seeded
random input. A port must return the same value of the same type, or raise
the same exception class with the same message. Every test here skips
where the module is not built.
"""

import collections
import enum
import functools
import importlib.util
import random

import pytest

from cronstable import _json, tui

pytest.importorskip("cronstable._native")


def _load_copy(module, monkeypatch, native):
    """A fresh copy of ``module``, with or without the native ports."""
    with monkeypatch.context() as patch:
        if native:
            patch.delenv("CRONSTABLE_NATIVE", raising=False)
        else:
            patch.setenv("CRONSTABLE_NATIVE", "0")
        spec = importlib.util.spec_from_file_location(
            "%s_copy_%s" % (module.__name__, "native" if native else "pure"),
            module.__file__,
        )
        copy = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(copy)
    return copy


def _copy_fixture(module, native):
    @pytest.fixture(scope="module")
    def fixture():
        with pytest.MonkeyPatch.context() as patch:
            return _load_copy(module, patch, native)

    return fixture


native_json = _copy_fixture(_json, native=True)
pure_json = _copy_fixture(_json, native=False)
native_tui = _copy_fixture(tui, native=True)
pure_tui = _copy_fixture(tui, native=False)


def _outcome(fn, *args):
    try:
        value = fn(*args)
    except Exception as exc:  # noqa: BLE001 - the outcome under test
        return ("raise", type(exc).__name__, str(exc))
    return ("return", type(value).__name__, value)


def _assert_same(native_fn, python_fn, cases):
    kinds = collections.Counter()
    for args in cases:
        want = _outcome(python_fn, *args)
        assert _outcome(native_fn, *args) == want, args
        kinds[want[0]] += 1
    return kinds


class _Dict(dict):
    pass


class _List(list):
    pass


class _Str(str):
    pass


class _Int(int):
    pass


class _Float(float):
    pass


class _Enum(enum.IntEnum):
    SMALL = 1
    WIDE = 2**64


_Pair = collections.namedtuple("_Pair", "a b")

_INTS = [0, -1, 2**63 - 1, 2**63, -(2**63), -(2**63) - 1, 2**64 - 1, 2**64]
_FLOATS = [0.0, -0.0, 1e308, 5e-324, float("inf"), float("-inf"), float("nan")]
_STRS = ["", "ascii", "é", "中", "\U0001f600", "\ud800", "a\udbffb"]
_ODD = [
    _Str("\ud800"),
    _Int(2**64),
    _Float("nan"),
    _Enum.SMALL,
    _Enum.WIDE,
    _Pair(1, float("nan")),
    {1, 2},
    b"bytes",
    object(),
]


def _chain(depth, kinds, tip):
    obj = tip
    for level in reversed(range(depth)):
        kind = kinds[level % len(kinds)]
        obj = {"k": obj} if kind == "d" else [obj] if kind == "l" else (obj,)
    return obj


def _gate_cases(seed, rounds):
    leaves = _INTS + _FLOATS + _STRS + _ODD + [True, False, None]
    for leaf in leaves:
        yield (leaf,)
        yield ({"v": leaf},)
        yield ([1, leaf],)
        yield ((leaf,),)
        yield (_Dict(v=leaf),)
        yield (_List([leaf]),)
    for key in _STRS + [1, None, True, (1,), _Str("k"), _Str("\ud800")]:
        yield ({key: 1},)
    for depth in (_json.MAX_DEPTH - 1, _json.MAX_DEPTH, _json.MAX_DEPTH + 1):
        for kinds in ("d", "l", "t", "dl", "ld", "tdl"):
            for tip in (1, float("nan"), "\ud800", 2**64, {}):
                yield (_chain(depth, kinds, tip),)
    depths = (0, 5, _json.MAX_DEPTH, -1, True, 1.5, 2**70, _Int(3), None)
    for depth in depths:
        yield ({"a": [1.5]}, depth)
        yield ([], depth)
    loop = []
    loop.append(loop)
    yield (loop,)
    rng = random.Random(seed)

    def doc(level):
        roll = rng.random()
        if level > 4 or roll < 0.35:
            return rng.choice(leaves) if rng.random() < 0.3 else rng.random()
        size = rng.choice([0, 1, 3])
        if roll < 0.6:
            keys = _STRS + ["key"] * 20 + [7]
            return {rng.choice(keys): doc(level + 1) for _ in range(size)}
        if roll < 0.9:
            return [doc(level + 1) for _ in range(size)]
        return tuple(doc(level + 1) for _ in range(size))

    for _ in range(rounds):
        yield (doc(0),)


def test_the_swap_follows_cronstable_native(
    native_json, pure_json, native_tui, pure_tui
):
    pairs = [
        (native_json, pure_json, name)
        for name in ("ensure_portable", "_ensure_finite", "_has_wide_int_run")
    ]
    pairs.append((native_tui, pure_tui, "cut_to_width"))
    for native, pure, name in pairs:
        assert isinstance(getattr(native, name), functools.partial), name
        assert not isinstance(getattr(pure, name), functools.partial), name


def test_ensure_portable_matches_python(native_json, pure_json):
    kinds = _assert_same(
        native_json.ensure_portable,
        pure_json.ensure_portable,
        _gate_cases(1, 3000),
    )
    # the corpus reaches both outcomes often
    assert kinds["raise"] > 500 and kinds["return"] > 500


def test_ensure_finite_matches_python(native_json, pure_json):
    kinds = _assert_same(
        native_json._ensure_finite,
        pure_json._ensure_finite,
        _gate_cases(2, 3000),
    )
    assert kinds["raise"] > 150 and kinds["return"] > 500


def test_dumps_bytes_matches_python(native_json, pure_json):
    # the swap reaches dumps_bytes, which looks its gate up at call time
    _assert_same(
        native_json.dumps_bytes, pure_json.dumps_bytes, _gate_cases(3, 500)
    )


def test_gates_hand_other_call_forms_to_python(native_json, pure_json):
    # Only gate(obj) and gate(obj, <int>) take the native walk. A keyword,
    # an explicit None or an extra argument goes to the Python function,
    # which decides the call (and words any TypeError) itself.
    for name in ("ensure_portable", "_ensure_finite"):
        native, pure = getattr(native_json, name), getattr(pure_json, name)
        for obj in ({"a": [1.5]}, [], 1, float("nan")):
            for depth in (3, None, _Int(3), _json.MAX_DEPTH + 1):
                assert _outcome(
                    functools.partial(native, _depth=depth), obj
                ) == _outcome(functools.partial(pure, _depth=depth), obj)
            assert _outcome(native, obj, 1, 2) == _outcome(pure, obj, 1, 2)


def test_each_module_copy_binds_its_own_python_gate(monkeypatch):
    # A port hands rule violations to the Python function it was bound to,
    # so a second copy of the module (the no-orjson test copies) must raise
    # its own UnsupportedValue, never the first copy's.
    copy = _load_copy(_json, monkeypatch, native=True)
    assert isinstance(copy.ensure_portable, functools.partial)
    for gate in (copy.ensure_portable, copy._ensure_finite):
        with pytest.raises(copy.UnsupportedValue) as caught:
            gate({"v": float("nan")})
        assert not isinstance(caught.value, _json.UnsupportedValue)


def test_has_wide_int_run_matches_python(native_json, pure_json):
    rng = random.Random(4)
    alphabet = b"0123456789" * 3 + b'{}[]:,"-.eE abc'

    def cases():
        for run in (0, 18, 19, 20):
            for pad in (b"", b"x", b"-", b"1.5,"):
                data = pad + b"7" * run + pad
                yield (data,)
                yield (bytearray(data),)
                yield (memoryview(data),)
                yield (data.decode(),)
        yield ("١" * 19,)  # Arabic-Indic digits match the str regex
        yield ("１" * 19,)  # and so do fullwidth digits
        yield (type("_Bytes", (bytes,), {})(b"1" * 19),)
        for _ in range(3000):
            size = rng.randint(0, 60)
            yield (bytes(rng.choice(alphabet) for _ in range(size)),)

    _assert_same(
        native_json._has_wide_int_run, pure_json._has_wide_int_run, cases()
    )


_TEXT = [
    "abc",
    "hello world",
    " ",
    "\t",
    "\x07",
    "\x7f",
    "é",
    "­",  # soft hyphen: one cell, unlike other Cf characters
    "́",  # combining acute: zero cells
    "​",  # zero-width space: zero cells
    "中文",  # wide: two cells each
    "\U0001f600",
    "\ud800",
    "\u009b",  # C1 CSI
    "│",
]
_ESCAPES = [
    "\x1b[0m",
    "\x1b[1;32m",
    "\x1b[38;5;208m",
    "\x1b[m",
    "\x1b[2J",
    "\x1b[?25h",
    "\x1b[12",
    "\x1b[",
    "\x1b]0;title\x07",
    "\x1b]52;c;Zm9v\x1b\\",
    "\x1b]8;;x",
    "\x1bPq#0\x1b\\",
    "\x1b(B",
    "\x1b7",
    "\x1b",
    "\x1b\x1b",
    "\x1b \x01",
]


def test_cut_to_width_matches_python(native_tui, pure_tui):
    rng = random.Random(5)
    tokens = _TEXT + _ESCAPES

    def cases():
        for token in tokens:
            for width in (-1, 0, 1, 2, 3, 80):
                yield (token + "ab" + token, width)
        for row in ("abc", "\x1b[31mx", "中"):
            for width in (True, _Int(3), 3.0, None, 2**70, -(2**70)):
                yield (row, width)
            yield (_Str(row), 3)
        for _ in range(3000):
            size = rng.randint(0, 12)
            row = "".join(rng.choice(tokens) for _ in range(size))
            yield (row, rng.choice([1, 2, 5, 10, 40, 120]))

    _assert_same(native_tui.cut_to_width, pure_tui.cut_to_width, cases())
