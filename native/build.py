"""Build the optional native module, cronstable._native, from this crate.

The module holds Rust ports of four pure functions:
``cronstable._json.ensure_portable``, ``cronstable._json._ensure_finite``,
``cronstable._json._has_wide_int_run`` and ``cronstable.tui.cut_to_width``.
When it is importable, those modules use the ports; without it they use
their Python code. Results and exceptions are the same either way, and
``CRONSTABLE_NATIVE=0`` selects the Python code for one run.

The build needs a Rust toolchain (cargo) and compiles against the Python
that runs this script, so run it with the interpreter that will import
cronstable:

    python native/build.py           # build and install in place
    python native/build.py --remove  # delete the built module
"""

import argparse
import glob
import os
import shutil
import subprocess
import sys
import sysconfig

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CRATE = os.path.join(ROOT, "native")
PACKAGE = os.path.join(ROOT, "cronstable")
# cargo names the cdylib after the crate's [lib] name, per platform
ARTIFACTS = {"linux": "lib_native.so", "darwin": "lib_native.dylib"}


def destination():
    """The in-place path that ``import cronstable._native`` loads."""
    suffix = sysconfig.get_config_var("EXT_SUFFIX")
    return os.path.join(PACKAGE, "_native" + suffix)


def installed():
    """Every built copy of the module, for any interpreter."""
    pattern = os.path.join(PACKAGE, "_native.*")
    return [p for p in glob.glob(pattern) if not p.endswith(".pyi")]


def build():
    cargo = shutil.which("cargo")
    if cargo is None:
        sys.exit("cargo not found; install a Rust toolchain from rustup.rs")
    env = dict(
        os.environ,
        # build against this interpreter, and as an extension module that
        # takes the interpreter's symbols at load time
        PYO3_PYTHON=sys.executable,
        PYO3_BUILD_EXTENSION_MODULE="1",
    )
    manifest = os.path.join(CRATE, "Cargo.toml")
    subprocess.run(
        [cargo, "build", "--release", "--manifest-path", manifest],
        check=True,
        env=env,
    )
    name = ARTIFACTS.get(sys.platform, "_native.dll")
    built = os.path.join(CRATE, "target", "release", name)
    target = destination()
    shutil.copyfile(built, target)
    print("installed", os.path.relpath(target, ROOT))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--remove",
        action="store_true",
        help="delete the built module so cronstable uses its Python code",
    )
    args = parser.parse_args(argv)
    if args.remove:
        for path in installed():
            os.remove(path)
            print("removed", os.path.relpath(path, ROOT))
        return
    build()


if __name__ == "__main__":
    main()
