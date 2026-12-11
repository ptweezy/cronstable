"""The inventory of the package's hash calls.

``wiki/Cryptographic-Inventory.md`` lists every hash the package takes. The
tests here read the package's source and hold it to that page: a hash
outside a security role is SHA-256, a security hash names the algorithms
the page lists for it, every hash is reached as ``hashlib.<name>``, and
every call passes its data alone. The ``fips-mode`` job in
``.github/workflows/release.yml`` runs this file on a FIPS provider.
"""

import ast
import pathlib

import pytest

from cronstable import cluster

# The algorithms of the hashes outside a security role.
_ALGORITHMS = {"sha256"}

# Every place that takes a hash for a security job, as (file, function),
# with the algorithms it names. Each one either follows the profile or
# belongs to a push suite, and is listed in
# wiki/Cryptographic-Inventory.md.
_SECURITY_HASHES = {
    ("push.py", "_keyed_id"): {"sha256", "sha384"},
    ("push.py", "key_fingerprint"): {"sha256", "sha384"},
    ("fingerprint.py", "<module>"): {"sha256", "sha384"},
    ("jobstate.py", "_sha384_hex"): {"sha384"},
    ("jobcli.py", "_verify_payload"): {"sha384"},
    ("state.py", "_put_blob_sync"): {"sha256"},
}

_PACKAGE = pathlib.Path(cluster.__file__).parent


def _hash_references():
    """``(file, function, algorithm, line)`` per hashlib use in the package.

    A use is any ``hashlib.<name>`` expression: a call, or a constructor
    handed on to be called later.
    """
    for path in sorted(_PACKAGE.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        owner = {}
        for node in ast.walk(tree):
            for child in ast.iter_child_nodes(node):
                owner[child] = node
        for node in ast.walk(tree):
            if not (
                isinstance(node, ast.Attribute)
                and isinstance(node.value, ast.Name)
                and node.value.id == "hashlib"
            ):
                continue
            scope = node
            while scope in owner and not isinstance(
                scope, (ast.FunctionDef, ast.AsyncFunctionDef)
            ):
                scope = owner[scope]
            name = getattr(scope, "name", "<module>")
            file = path.relative_to(_PACKAGE).as_posix()
            yield file, name, node.attr, node.lineno


def test_sha256_is_the_only_hash_outside_a_security_role():
    others = [
        "{}:{} in {} names {}".format(file, line, function, algorithm)
        for file, function, algorithm, line in _hash_references()
        if algorithm not in _SECURITY_HASHES.get((file, function), _ALGORITHMS)
    ]
    assert others == [], (
        "a new algorithm joins _ALGORITHMS or _SECURITY_HASHES, and the "
        "inventory page, and has to be one that a FIPS provider has: "
        "{}".format(others)
    )


def test_each_security_hash_is_where_the_inventory_lists_it():
    found = {}
    for file, function, algorithm, _line in _hash_references():
        if (file, function) in _SECURITY_HASHES:
            found.setdefault((file, function), set()).add(algorithm)
    # an entry whose use is gone would let the list rot
    assert found == _SECURITY_HASHES


def _extra_hash_arguments(source):
    """What the ``hashlib.<name>(...)`` calls in ``source`` pass beyond their
    data, as ``(line, argument)`` pairs.

    A call that passes its data alone is a security caller's call, which
    OpenSSL in FIPS mode serves from its FIPS provider.
    ``usedforsecurity=False`` lets OpenSSL answer from another provider. A
    Python that serves ``hashlib`` from OpenSSL alone, such as RHEL's in
    FIPS mode, refuses every other argument, the ``digest_size`` of BLAKE2
    included.
    """
    for node in ast.walk(ast.parse(source)):
        if not (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and isinstance(node.func.value, ast.Name)
            and node.func.value.id == "hashlib"
        ):
            continue
        if len(node.args) > 1:
            yield node.lineno, "a second positional argument"
        for keyword in node.keywords:
            yield node.lineno, keyword.arg or "**"


def test_every_hash_call_passes_its_data_alone():
    problems = []
    for path in sorted(_PACKAGE.rglob("*.py")):
        file = path.relative_to(_PACKAGE).as_posix()
        for line, argument in _extra_hash_arguments(
            path.read_text(encoding="utf-8")
        ):
            problems.append("{}:{} passes {}".format(file, line, argument))
    assert problems == []


@pytest.mark.parametrize(
    "source, found",
    [
        ("hashlib.sha256(b'')", []),
        ("hashlib.sha256()", []),
        ("hashlib.sha256(b'', usedforsecurity=False)", ["usedforsecurity"]),
        ("hashlib.blake2b(b'', digest_size=16)", ["digest_size"]),
        ("hashlib.new('sha256', b'')", ["a second positional argument"]),
        ("hashlib.sha256(b'', **options)", ["**"]),
    ],
)
def test_the_argument_check_sees_each_argument_beyond_the_data(source, found):
    assert [what for _line, what in _extra_hash_arguments(source)] == found


def _other_routes_to_a_hash(source):
    """What in ``source`` reaches a hash some other way than
    ``hashlib.<name>``, as ``(line, problem)`` pairs.

    The inventory reads ``hashlib.<name>`` expressions, so a hash reached
    under an alias, through the module object, or by an algorithm name
    in a string would pass it unseen.
    """
    tree = ast.parse(source)
    modules = ("hashlib", "hmac", "_hashlib")
    attribute_values = {
        id(node.value)
        for node in ast.walk(tree)
        if isinstance(node, ast.Attribute)
    }
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "_hashlib" or (
                    alias.name in modules and alias.asname
                ):
                    yield (
                        node.lineno,
                        "imports {} as {}".format(
                            alias.name, alias.asname or alias.name
                        ),
                    )
        elif isinstance(node, ast.ImportFrom) and node.module in modules:
            yield node.lineno, "imports names from {}".format(node.module)
        elif (
            isinstance(node, ast.Name)
            and node.id in modules
            and id(node) not in attribute_values
        ):
            yield node.lineno, "hands the {} module on".format(node.id)
        elif isinstance(node, ast.Constant) and node.value in modules:
            yield node.lineno, "names {} in a string".format(node.value)
        elif (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and isinstance(node.func.value, ast.Name)
            and node.func.value.id == "hmac"
            and node.func.attr in ("new", "digest")
        ):
            digest = node.args[2] if len(node.args) > 2 else None
            for keyword in node.keywords:
                if keyword.arg in ("digestmod", "digest"):
                    digest = keyword.value
            if not (
                isinstance(digest, ast.Attribute)
                and isinstance(digest.value, ast.Name)
                and digest.value.id == "hashlib"
            ):
                yield node.lineno, "names an HMAC digest outside hashlib"


def test_every_hash_is_reached_as_a_hashlib_attribute():
    problems = []
    for path in sorted(_PACKAGE.rglob("*.py")):
        file = path.relative_to(_PACKAGE).as_posix()
        for line, problem in _other_routes_to_a_hash(
            path.read_text(encoding="utf-8")
        ):
            problems.append("{}:{} {}".format(file, line, problem))
    assert problems == []


@pytest.mark.parametrize(
    "source, problem",
    [
        ("from hashlib import md5", "imports names from hashlib"),
        ("import hashlib as hl", "imports hashlib as hl"),
        ("import _hashlib", "imports _hashlib as _hashlib"),
        ("import hashlib\nh = hashlib", "hands the hashlib module on"),
        (
            "import hashlib\ngetattr(hashlib, 'md5')",
            "hands the hashlib module on",
        ),
        (
            "import importlib\nimportlib.import_module('hashlib')",
            "names hashlib in a string",
        ),
        (
            "import hmac\nhmac.new(b'k', b'm', 'sha1')",
            "names an HMAC digest outside hashlib",
        ),
        (
            "import hmac\nhmac.digest(b'k', b'm', digest='md5')",
            "names an HMAC digest outside hashlib",
        ),
        ("import hmac\nhmac.new(b'k', b'm')", "names an HMAC digest"),
    ],
)
def test_the_route_check_sees_each_other_route(source, problem):
    found = [text for _line, text in _other_routes_to_a_hash(source)]
    assert len(found) == 1 and found[0].startswith(problem), found


def test_the_route_check_passes_the_plain_forms():
    source = (
        "import hashlib\nimport hmac\n"
        "hashlib.sha384(b'x').hexdigest()\n"
        "hmac.new(b'k', b'm', hashlib.sha384)\n"
        "hmac.new(b'k', b'm', digestmod=hashlib.sha384)\n"
        "hmac.compare_digest('a', 'b')\n"
    )
    assert list(_other_routes_to_a_hash(source)) == []
