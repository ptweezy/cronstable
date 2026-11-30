# Native ports

This crate builds `cronstable._native`, an optional extension module that
replaces four pure Python functions with Rust ports. cronstable runs the same
way without it; the module only makes these functions faster.

| Function | What it checks or does | When it runs |
|---|---|---|
| `cronstable._json.ensure_portable` | Rejects values that orjson and the standard library would write differently | `dumps_bytes()` calls when orjson isn't installed |
| `cronstable._json._ensure_finite` | Rejects non-finite floats and nesting deeper than `MAX_DEPTH` | `dumps_bytes()` calls when orjson is installed |
| `cronstable._json._has_wide_int_run` | Looks for a run of 19 digits, which could be an out-of-range integer | Every `loads()` call |
| `cronstable.tui.cut_to_width` | Cuts a styled terminal row to a number of cells | Rows that the terminal dashboard paints |

These four have rules that come from fixed contracts: orjson's integer window
and depth limit, the 64-bit integer range, and the ECMA-48 escape-sequence
grammar. That makes them unlikely to change, so a second implementation in
Rust is cheap to keep in step.

## How the ports match the Python functions

When `cronstable._native` is importable, `cronstable._json` and
`cronstable.tui` replace each function as they load. The replacement is a
`functools.partial` that binds the port to a small object holding the
original Python function and the constants the port reads, such as
`MAX_DEPTH`. Each copy of a module binds its own functions, so a test that
loads a second copy of `cronstable._json` gets that copy's
`UnsupportedValue`.

A port decides only inputs that are exact built-in types and passes every
other input to the original Python function:

- The JSON gates never raise on their own. When a value breaks a rule, or
  has a type the Python dispatch has to see (a subclass, or a type the gate
  doesn't know), the gate passes the whole input to the Python function,
  and that function raises its exception with its message. A call with a
  keyword argument, an explicit `None` depth, or an extra argument also
  goes to the Python function.
- `_has_wide_int_run` scans `bytes` and `bytearray`. A `str` goes to the
  Python function, because its regex matches every Unicode decimal digit,
  and so does any other buffer.
- `cut_to_width` cuts rows of exact `str` to an exact `int` width. It
  measures non-ASCII characters with `cronstable.tui.char_width`, which
  reads the running interpreter's `unicodedata`, so widths match on every
  Python version. A row with any other type goes to the Python function.

Results are the same value of the same type, and exceptions are the same
class with the same message.

## Build the module

You need a Rust toolchain with `cargo` (see [rustup.rs](https://rustup.rs))
and the Python interpreter that imports cronstable. From the repository root,
run:

```bash
python native/build.py
```

The script builds the crate in release mode against the interpreter that runs
it and copies the result into the package, for example to
`cronstable/_native.cpython-314-x86_64-linux-gnu.so`. Git ignores the built
file.

To use the Python functions again, remove the module:

```bash
python native/build.py --remove
```

To use the Python functions for a single run without removing anything, set
`CRONSTABLE_NATIVE=0`.

## Performance

These figures come from an AMD Ryzen 7 9800X3D with Python 3.14 and
orjson 3.13. The inputs are calls recorded from `benchmarks/bench.py` and
from the demo instance in `example/demo-instance`.

| Function | Python | Rust | Speedup |
|---|---:|---:|---:|
| `ensure_portable` | 12.3 µs | 1.3 µs | 9.6x |
| `_ensure_finite` | 7.3 µs | 0.9 µs | 8.0x |
| `_has_wide_int_run` | 2.2 µs | 0.16 µs | 13x |
| `cut_to_width` | 2.6 µs | 0.18 µs | 15x |

The public calls that wrap the JSON gates gain less, because they also
serialize or parse: `dumps_bytes()` runs 3.2 times as fast with orjson and
1.5 times as fast without it, and `loads()` runs 1.1 times as fast. In the
benchmark suite, painting the terminal dashboard's job table and DAG graph
takes about a third as long, and `json.roundtrip_orjson_3k` takes a little
over half as long. An idle daemon spends little time in these functions, so
its CPU use barely changes.

## Test the ports

`tests/test_native.py` loads two copies of each module, one with the ports and
one with `CRONSTABLE_NATIVE=0`, and compares them on boundary values and on
seeded random input. The tests skip when the module isn't built.

`cargo test` runs the Rust unit tests for the escape-sequence and digit-run
scanners. It links against `libpython`, so it needs the Python development
library (for example, the `libpython3.14-dev` package on Debian and Ubuntu).

## Limits

- The wheel, the container images, and the release binaries don't include
  the module, and CI doesn't build it.
- The module supports the GIL-enabled build of CPython 3.11 and later. It
  declares that it needs the GIL, so it isn't built for free-threaded Python.
