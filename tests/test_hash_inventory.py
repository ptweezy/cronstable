"""The inventory of the package's hash calls.

``wiki/Cryptographic-Inventory.md`` lists the hashes that do a security
job. The tests here read the package's source and hold it to that list:
every other ``hashlib`` call passes ``usedforsecurity=False``, every hash
is reached as ``hashlib.<name>``, and every call passes its data and
``usedforsecurity`` alone. The ``fips-mode`` job in
``.github/workflows/release.yml`` runs this file on a FIPS provider.
"""

import ast
import pathlib

import pytest

from cronstable import cluster

# Every place that takes a hash for a security job, as (file, function),
# with the algorithms it names. Each one is listed in
# wiki/Cryptographic-Inventory.md. A hashlib call outside this table must
# pass usedforsecurity=False, which is also what lets it run on a FIPS
# provider.
_SECURITY_HASHES = {
    ("push.py", "_keyed_id"): {"sha256"},
    ("push.py", "key_fingerprint"): {"sha256"},
    ("fingerprint.py", "job_set_id"): {"sha256"},
    ("state.py", "_put_blob_sync"): {"sha256"},
}

_PACKAGE = pathlib.Path(cluster.__file__).parent


def _hash_references():
    """``(file, function, algorithm, marked)`` per hashlib use in the package.

    A use is any ``hashlib.<name>`` expression: a call, or a constructor
    handed on to be called later. ``marked`` says whether it is a call that
    passes ``usedforsecurity=False``.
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
            call = owner.get(node)
            marked = (
                isinstance(call, ast.Call)
                and call.func is node
                and any(
                    keyword.arg == "usedforsecurity"
                    and isinstance(keyword.value, ast.Constant)
                    and keyword.value.value is False
                    for keyword in call.keywords
                )
            )
            scope = node
            while scope in owner and not isinstance(
                scope, (ast.FunctionDef, ast.AsyncFunctionDef)
            ):
                scope = owner[scope]
            name = getattr(scope, "name", "<module>")
            file = path.relative_to(_PACKAGE).as_posix()
            yield file, name, node.attr, marked, node.lineno


def test_every_hash_outside_the_inventory_is_marked_non_security():
    unmarked = []
    seen = set()
    for file, function, _algorithm, marked, line in _hash_references():
        if (file, function) in _SECURITY_HASHES:
            seen.add((file, function))
        elif not marked:
            unmarked.append("{}:{} in {}".format(file, line, function))
    assert unmarked == [], (
        "a hashlib use outside the security inventory must pass "
        "usedforsecurity=False, or join _SECURITY_HASHES and the inventory "
        "page: {}".format(unmarked)
    )
    # an entry whose use is gone would let the list rot
    assert seen == set(_SECURITY_HASHES)


def test_each_security_hash_names_the_algorithms_the_inventory_lists():
    found = {}
    for file, function, algorithm, marked, _line in _hash_references():
        if (file, function) in _SECURITY_HASHES and not marked:
            found.setdefault((file, function), set()).add(algorithm)
    assert found == _SECURITY_HASHES


def _extra_hash_arguments(source):
    """What the ``hashlib.<name>(...)`` calls in ``source`` pass beyond the
    data and ``usedforsecurity``, as ``(line, argument)`` pairs.

    A Python that serves ``hashlib`` from OpenSSL alone, such as RHEL's in
    FIPS mode, takes those two arguments and refuses any other, the
    ``digest_size`` of BLAKE2 included.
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
            if keyword.arg != "usedforsecurity":
                yield node.lineno, keyword.arg or "**"


def test_every_hash_call_passes_the_data_and_the_security_flag_alone():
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
        ("hashlib.blake2b(b'', digest_size=16)", ["digest_size"]),
        ("hashlib.blake2b(b'', usedforsecurity=False)", []),
        ("hashlib.sha256(b'')", []),
        ("hashlib.sha256()", []),
        ("hashlib.new('sha256', b'')", ["a second positional argument"]),
        ("hashlib.blake2b(b'', **options)", ["**"]),
    ],
)
def test_the_argument_check_sees_what_an_openssl_constructor_refuses(
    source, found
):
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
