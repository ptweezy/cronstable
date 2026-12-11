"""Verify a just-installed optional extra actually works; exit nonzero if not.

The release binary jobs and the container image builds let the optional
extras compile from sdist on arches with no prebuilt wheel. A source build,
especially under QEMU emulation, can succeed yet be subtly miscompiled, and
cronstable prefers each of these packages whenever it is merely importable:

- uvloop: the frozen binary swaps in its event loop at start-up
  (cronstable.__main__._new_event_loop) and launches every job through it.
  A broken build crashes the daemon at boot, and a loop that cannot launch
  a subprocess fails every job, instead of falling back to stock asyncio.
  A prebuilt wheel can fail the second way too: the uvloop 0.24.0
  manylinux wheels install on glibc 2.17, are compiled against glibc 2.28,
  and start a job's session with a posix_spawn flag that glibc older than
  2.26 rejects.
- orjson: every durable-state and cluster-gossip read/write routes through
  it when importable (cronstable._json); a broken build would corrupt the
  state store instead of falling back to the stdlib json.
- isal: every gzipped web and cluster response, and every compressed
  reply aiohttp reads, goes through it when importable (cronstable._gzip);
  a broken build would send streams no client can decode instead of
  falling back to the stdlib zlib.
- pynacl: a broken bundled libsodium corrupts or crashes every push alert;
  with it absent, the daemon's fail-closed config check reports push as
  unavailable instead of sealing garbage.
- cryptography: importable is not sealable. The HPKE module can be present
  while the OpenSSL underneath has no ML-KEM, which no import can see, so the
  probe seals X-Wing for real. Absent or demoted here, the daemon advertises
  `x25519` only and refuses `xwing` pairings, which costs post-quantum
  sealing without costing anyone a page.
- zeroconf: pure Python (no miscompile risk); its probe only proves the
  install produced an importable package, async surface included, before
  the bundle is frozen.

Each probe exercises the real code path the daemon depends on. The caller
uninstalls the package on a nonzero exit, so a broken build is never frozen
or shipped and the runtime fallback (where one exists) engages.

Every probe here runs in the BUILD environment, before PyInstaller freezes
anything, so it answers what the venv can do rather than what the artifact
carries. The release lanes close that gap on the far side of the freeze:
`--validate-config -c pyinstaller/smoke-push.yaml` proves the frozen bundle
reaches PyNaCl and zeroconf, and `--sealable-suites` prints the suites it
can really seal, which the lanes bundling cryptography require to include
`xwing`.

Exit 0 (nothing to verify) when the package is not installed at all: the
arch had no wheel and the optional source build was skipped or failed;
that artifact simply ships without the extra.

Usage: python pyinstaller/verify_extra.py
       {uvloop|orjson|isal|pynacl|cryptography|zeroconf}
"""

import importlib.util
import sys

#: Seconds the uvloop probe gives its child to start, report, and exit. An
#: emulated build starts an interpreter slowly, so the limit is generous. A
#: child that outlives it is wedged.
_SPAWN_TIMEOUT = 120

#: What the uvloop probe's child runs. It prints its own process group,
#: which must be the group that its pid names.
_SPAWN_CHILD = "import os, sys; sys.stdout.write(str(os.getpgrp()))"


def _verify_uvloop():
    import asyncio
    import contextlib
    import os

    import uvloop

    from cronstable import platform

    async def launch():
        # The job launcher's own spawn (cronstable.job.RunningJob.start):
        # the daemon's process-group arguments, an explicit environment as
        # in the frozen binary, and both output pipes.
        try:
            proc = await asyncio.create_subprocess_exec(
                sys.executable,
                "-c",
                _SPAWN_CHILD,
                env=dict(os.environ),
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                **platform.new_process_group_kwargs(),
            )
        except Exception as exc:  # noqa: BLE001  (whatever the loop raises)
            raise AssertionError(
                "cannot launch a subprocess: %s: %s"
                % (type(exc).__name__, exc)
            ) from exc
        try:
            out, err = await asyncio.wait_for(
                proc.communicate(), _SPAWN_TIMEOUT
            )
        except TimeoutError:
            # The child is wedged or the loop missed its exit. End it, and
            # let the loop collect what it can before the loop closes.
            with contextlib.suppress(OSError):
                proc.kill()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(proc.communicate(), 5)
            raise AssertionError(
                "the subprocess did not finish within %s seconds"
                % _SPAWN_TIMEOUT
            ) from None
        if proc.returncode != 0:
            raise AssertionError(
                "the subprocess exited with status %s: %s"
                % (proc.returncode, err.decode(errors="replace").strip())
            )
        # The launcher sends a job's signals to the process group that its
        # pid names (cronstable.platform.kill_process_group), so the child
        # must lead that group.
        group = out.decode(errors="replace")
        if group != str(proc.pid):
            raise AssertionError(
                "the subprocess with pid %d runs in process group %r, "
                "not its own" % (proc.pid, group)
            )

    loop = uvloop.new_event_loop()
    try:
        loop.run_until_complete(launch())
    finally:
        loop.close()
    return "runs a loop and launches a subprocess in its own process group"


def _verify_orjson():
    import orjson

    # Exercise exactly what cronstable._json.dumps_bytes/loads depend on:
    # compact bytes output, the OPT_SORT_KEYS path, and a lossless
    # round-trip including non-ASCII (orjson emits raw UTF-8). A
    # miscompiled build typically fails here.
    sample = {
        "schemaVersion": "v1",
        "z": 1,
        "a": "café ☃ 日本",
        "n": [1, 2.5, True, None],
    }
    blob = orjson.dumps(sample, option=orjson.OPT_SORT_KEYS)
    if not isinstance(blob, bytes) or orjson.loads(blob) != sample:
        raise AssertionError("round-trip mismatch (miscompiled?)")
    return "imports and round-trips"


def _verify_isal():
    import gzip

    from isal import isal_zlib

    from cronstable import _gzip

    # The daemon's own compressor, read back by the stdlib, and the inflate
    # aiohttp runs on compressed replies. A miscompiled ISA-L can import yet
    # emit or accept a corrupt stream.
    if _gzip.backend() is not isal_zlib:
        raise AssertionError("cronstable._gzip did not select isal")
    sample = b'{"name":"backup","status":"ok"}' * 512 + "café ☃".encode()
    if gzip.decompress(_gzip.gzip_body(sample)) != sample:
        raise AssertionError("gzip round-trip mismatch (miscompiled?)")
    inflater = isal_zlib.decompressobj(wbits=31)
    if inflater.decompress(gzip.compress(sample)) != sample:
        raise AssertionError("gunzip mismatch (miscompiled?)")
    return "gzips and gunzips round-trip"


def _verify_pynacl():
    from nacl.public import PrivateKey, SealedBox

    message = b"cronstable push self-test \xf0\x9f\x94\x94"
    device = PrivateKey.generate()
    sealed = SealedBox(device.public_key).encrypt(message)
    if SealedBox(device).decrypt(sealed) != message:
        raise AssertionError("sealed-box round-trip mismatch")
    return "sealed-box round-trip ok"


def _verify_cryptography():
    from cronstable import push

    # The daemon's own probe, not a reimplementation: it seals a message to a
    # throwaway X-Wing key through the same suite the alert path uses, so a
    # pass here means this build really seals `xwing`. It logs the underlying
    # reason on failure, as it does on the daemon's first /whoami.
    if not push._xwing_probe():
        raise AssertionError(
            "X-Wing probe seal failed (see the logged reason above); the "
            "HPKE module is present but this build cannot seal ML-KEM"
        )
    return "X-Wing probe seal ok"


def _verify_zeroconf():
    import zeroconf
    import zeroconf.asyncio  # noqa: F401  (the surface cronstable.discovery uses)

    return "imports (zeroconf %s)" % getattr(zeroconf, "__version__", "?")


#: extra name -> (module probed for presence, probe)
_PROBES = {
    "uvloop": ("uvloop", _verify_uvloop),
    "orjson": ("orjson", _verify_orjson),
    "isal": ("isal", _verify_isal),
    "pynacl": ("nacl", _verify_pynacl),
    # `cryptography`, not its HPKE submodule: a cryptography too old for the
    # module is installed-but-useless, which the probe must fail (so the
    # caller uninstalls it) rather than skip as "nothing to verify".
    "cryptography": ("cryptography", _verify_cryptography),
    "zeroconf": ("zeroconf", _verify_zeroconf),
}


def main(argv):
    if len(argv) != 2 or argv[1] not in _PROBES:
        print("usage: verify_extra.py {%s}" % "|".join(sorted(_PROBES)))
        return 2
    name = argv[1]
    module, probe = _PROBES[name]
    if importlib.util.find_spec(module) is None:
        print("%s not installed; nothing to verify" % name)
        return 0
    try:
        detail = probe()
    except Exception as exc:  # noqa: BLE001  (any breakage means: do not ship)
        print("%s verification FAILED: %s" % (name, exc), file=sys.stderr)
        return 1
    print("%s verified: %s" % (name, detail))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
