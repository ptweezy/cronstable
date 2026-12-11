#!/bin/sh
# Install ONE optional extra into the current build env and prove it works,
# with the failure policy the calling lane chose. The release binary lanes
# bundle uvloop, pynacl, cryptography and zeroconf in per-lane subsets and
# policies; this replaces their hand-spelled install+verify blocks so the
# choreography lives once. orjson stays on install_orjson.sh (it carries its
# own Rust source-build ladder and stays best-effort everywhere).
#
# Everything here happens in the BUILD env. The lanes that bundle
# cryptography also gate the frozen artifact on `cronstable
# --sealable-suites`, which no build-env probe can stand in for.
#
# Usage: install_extra.sh NAME SPEC hard|soft|wheel [FALLBACK]
#   NAME      verify_extra.py probe name, also the pip name to uninstall
#   SPEC      @ uses the requirement generated from pyproject.toml: the
#             floor, and for uvloop its cap. @,<51 adds a lane-specific
#             cap. A full requirement also works (e.g. the zeroconf
#             version resolved by the release source-offer job).
#   hard      install and verify must both succeed, else exit nonzero. On
#             the lanes that pick this, a wheel always exists, so absence
#             means a broken build (a soft-fail would let a transient index
#             blip silently ship the artifact without the advertised extra).
#   soft      best-effort: a failed install just logs; a package that
#             installs but fails verify_extra.py (a source build, notably
#             under QEMU, can import yet be miscompiled) is uninstalled so a
#             broken extra is never frozen in. Always exits 0.
#   wheel     soft, from a prebuilt wheel only (--only-binary NAME), for
#             an extra whose source build yields nothing worth bundling.
#   FALLBACK  what the binary uses instead, for the soft-path log lines
#             (default: "not bundled").
#
# Optional env knobs (the same contract as install_orjson.sh):
#   PIP        install command    (default: pip)              e.g. "uv pip"
#   PIPUNINST  uninstall command  (default: "$PIP uninstall -y")
#   PY         python command     (default: python)           e.g. "uv run python"
#
# Deliberately NOT `set -e`: every outcome is policy-handled inline. $PIP is
# left unquoted on purpose so "uv pip" word-splits into two tokens.
set -u

PIP="${PIP:-pip}"
PY="${PY:-python}"
PIPUNINST="${PIPUNINST:-$PIP uninstall -y}"
here=$(dirname "$0")

usage="usage: install_extra.sh NAME SPEC hard|soft|wheel [FALLBACK]"
name="${1:?$usage}"
spec="${2:?$usage}"
policy="${3:?$usage}"
note="${4:-not bundled}"

case "$spec" in
    @*)
        cap=${spec#@}
        spec=$(cat "$here/requirements/$name.txt") || exit 2
        spec="$spec$cap"
        ;;
esac

case "$policy" in
    hard|soft|wheel) ;;
    *) echo "install_extra.sh: unknown policy \"$policy\" ($usage)" >&2; exit 2 ;;
esac

if [ "$policy" = "hard" ]; then
    $PIP install "$spec" || exit 1
    $PY "$here/verify_extra.py" "$name" || exit 1
    exit 0
fi

# soft: install wherever a wheel exists or a source build succeeds; a failed
# install is not an error, the binary uses the fallback. wheel: the same,
# minus the source build.
only_binary=""
if [ "$policy" = "wheel" ]; then
    only_binary="--only-binary $name"
fi
# $only_binary is unquoted on purpose: empty, it must add no argument.
if $PIP install $only_binary "$spec"; then
    :
else
    echo "$name unavailable; $note"
fi

# Prove the installed result actually works before it is frozen in, and drop
# it if not, so only a known-good build of the extra is ever shipped.
if $PY "$here/verify_extra.py" "$name"; then
    :
else
    # exit 2 is verify_extra.py's USAGE code (NAME is not one of its probe
    # names), not a probe failure. Folding the two together would
    # uninstall a healthy package over a typo and still exit 0, shipping
    # the binary without the extra and saying nothing. A bad name is a
    # build bug: fail loudly on both policies.
    status=$?
    if [ "$status" -eq 2 ]; then
        echo "install_extra.sh: \"$name\" is not a verify_extra.py probe name" >&2
        exit 2
    fi
    echo "$name: verification failed; uninstalling, $note"
    $PIPUNINST "$name" || true
fi
exit 0
