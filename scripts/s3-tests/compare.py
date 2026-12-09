"""Compare a Ceph s3-tests JUnit file with the tracked expected-failures list.

    compare.py JUNIT EXPECTED COLLECTED PYTEST_EXIT [--update]
    compare.py --self-test

Stdlib only; run with `python -I`. Check that pytest finished and JUnit covers every selected test
before comparing. Exit 0 when results match, 1 for differences, 2 for incomplete/invalid runs.
`--update` rewrites EXPECTED after validation: keep tags for failures and skips already listed,
add new failures with `# TODO`, and remove entries for passes and tests no longer collected.
"""

import argparse
import os
import sys
import tempfile
import xml.etree.ElementTree as ET

SEP = "  # "


def junit_address(node_id):
    path, bracket, param = node_id.partition("[")
    parts = path.split("::")
    parts[0] = parts[0].removesuffix(".py").replace("/", ".")
    return ".".join(parts[:-1]), parts[-1] + bracket + param


def read_junit(path):
    """Returns {(classname, name): "passed" | "failed" | "skipped"}."""
    results = {}
    root = ET.parse(path).getroot()
    if root.tag not in {"testsuite", "testsuites"}:
        raise ValueError(f"{path}: not a JUnit report")
    for case in root.iter("testcase"):
        tags = {child.tag for child in case}
        address = case.get("classname", ""), case.get("name", "")
        if "error" in tags:
            raise ValueError(f"pytest fixture error: {'::'.join(address)}")
        if "failure" in tags:
            outcome = "failed"
        elif "skipped" in tags:
            outcome = "skipped"
        else:
            outcome = "passed"
        if address in results:
            raise ValueError(f"duplicate JUnit result: {'::'.join(address)}")
        results[address] = outcome
    return results


def read_expected(path):
    """Returns (header lines, {nodeid: tag})."""
    header, entries = [], {}
    with open(path, encoding="utf-8") as f:
        for line in f.read().splitlines():
            if not entries and line.startswith("#"):
                header.append(line)
            elif line.strip():
                nid, sep, tag = line.partition(SEP)
                if not sep:
                    raise SystemExit(f"{path}: malformed line {line!r}")
                entries[nid] = tag
    return header, entries


def compare(results, expected):
    failed = sorted(n for n, o in results.items() if o == "failed")
    unexpected_failures = [n for n in failed if n not in expected]
    unexpected_passes = sorted(n for n in expected if results.get(n) == "passed")
    not_run = sorted(n for n in expected if n not in results)
    return unexpected_failures, unexpected_passes, not_run


def report(results, expected, lists, out):
    counts = {o: sum(1 for v in results.values() if v == o) for o in ("passed", "failed", "skipped")}
    expected_failed = sum(1 for n, o in results.items() if o == "failed" and n in expected)
    print(
        f"counts: total={len(results)} passed={counts['passed']} failed={counts['failed']} "
        f"expected_failed={expected_failed} skipped={counts['skipped']} listed={len(expected)}",
        file=out,
    )
    for title, items in zip(("unexpected failures", "unexpected passes", "not run"), lists):
        print(f"{title}: {len(items)}", file=out)
        for nid in items:
            print(f"  {nid}", file=out)


def updated(results, expected):
    return {
        n: expected.get(n, "TODO")
        for n, o in results.items()
        if o == "failed" or (o == "skipped" and n in expected)
    }


def write_expected(path, header, entries):
    with open(path, "w", encoding="utf-8") as f:
        for line in header:
            f.write(line + "\n")
        for nid in sorted(entries):
            f.write(f"{nid}{SEP}{entries[nid]}\n")


def validate_run(junit, inventory, pytest_exit):
    if pytest_exit not in {"0", "1"}:
        raise ValueError(f"pytest exited {pytest_exit or '(missing)'}")
    with open(inventory, encoding="utf-8") as f:
        node_ids = f.read().splitlines()
    selected = {junit_address(nid): nid for nid in node_ids}
    if not selected:
        raise ValueError("pytest selected no tests")
    if len(selected) != len(node_ids):
        raise ValueError("pytest collection has duplicate JUnit addresses")
    results = read_junit(junit)
    missing = selected.keys() - results.keys()
    extra = results.keys() - selected.keys()
    if missing or extra:
        raise ValueError(
            f"JUnit differs from pytest collection: {len(missing)} missing, {len(extra)} unexpected"
            + "".join(f"\n  missing: {selected[address]}" for address in sorted(missing))
            + "".join(f"\n  unexpected: {cls}::{name}" for cls, name in sorted(extra))
        )
    if pytest_exit != ("1" if "failed" in results.values() else "0"):
        raise ValueError(f"pytest exit {pytest_exit} disagrees with JUnit outcomes")
    return {selected[address]: outcome for address, outcome in results.items()}


def run(junit, expected_path, inventory, pytest_exit, update, out=sys.stdout):
    try:
        results = validate_run(junit, inventory, pytest_exit)
    except (OSError, ValueError, ET.ParseError) as error:
        print(f"Incomplete pytest run: {error}", file=out)
        return 2
    header, expected = read_expected(expected_path)
    lists = compare(results, expected)
    report(results, expected, lists, out)
    if update:
        expected = updated(results, expected)
        write_expected(expected_path, header, expected)
        print(f"updated {expected_path}: {len(expected)} lines", file=out)
        lists = compare(results, expected)
        report(results, expected, lists, out)
    return int(any(lists))


JUNIT_HEAD = '<?xml version="1.0" encoding="utf-8"?><testsuites><testsuite name="pytest">'
JUNIT_TAIL = "</testsuite></testsuites>"
CLS = 'classname="s3tests.functional.test_s3"'
LIST_HEAD = "# s3-tests 0000000000000000000000000000000000000000\n# markers: m\n"


def fixture_junit(cases):
    body = []
    for name, child in cases:
        inner = {"pass": "", "fail": '<failure message="x">x</failure>', "error": '<error message="x"/>',
                 "skip": '<skipped message="x"/>'}[child]
        body.append(f'<testcase {CLS} name="{name}" time="0.1">{inner}</testcase>')
    return JUNIT_HEAD + "".join(body) + JUNIT_TAIL


def self_test():
    import io

    def check(label, cases, listed, want, contains=None):
        with tempfile.TemporaryDirectory() as d:
            junit = os.path.join(d, "junit.xml")
            expected = os.path.join(d, "expected.txt")
            inventory = os.path.join(d, "collected.txt")
            with open(junit, "w", encoding="utf-8") as f:
                f.write(fixture_junit(cases))
            with open(expected, "w", encoding="utf-8") as f:
                f.write(LIST_HEAD + "".join(f"s3tests/functional/test_s3.py::{n}{SEP}acl\n" for n in listed))
            with open(inventory, "w", encoding="utf-8") as f:
                f.writelines(f"s3tests/functional/test_s3.py::{n}\n" for n, _ in cases)
            buf = io.StringIO()
            got = run(junit, expected, inventory, "1", False, buf)
            text = buf.getvalue()
            assert got == want, f"{label}: exit {got}, want {want}\n{text}"
            if contains:
                assert contains in text, f"{label}: {contains!r} not in\n{text}"
            print(f"ok {label}")

    base = [("test_a", "pass"), ("test_b", "fail"), ("test_c", "skip")]
    check("all expected", base, ["test_b"], 0)
    check("one new failure", base + [("test_d", "fail")], ["test_b"], 1,
          contains="  s3tests/functional/test_s3.py::test_d\n")
    check("listed test passes", base, ["test_a", "test_b"], 1,
          contains="unexpected passes: 1\n  s3tests/functional/test_s3.py::test_a\n")
    check("listed test absent from full collection", base, ["test_b", "test_z"], 1,
          contains="not run: 1\n  s3tests/functional/test_s3.py::test_z\n")
    check("fixture error is incomplete even when listed", base + [("test_e", "error")], ["test_b", "test_e"], 2)
    check("skipped is neither", base, ["test_b", "test_c"], 0, contains="unexpected passes: 0\nnot run: 0\n")
    check("skipped unlisted", base, ["test_b"], 0, contains="skipped=1")

    with tempfile.TemporaryDirectory() as d:
        junit = os.path.join(d, "junit.xml")
        expected = os.path.join(d, "expected.txt")
        inventory = os.path.join(d, "collected.txt")
        cases = base + [("test_d", "fail")]
        with open(junit, "w", encoding="utf-8") as f:
            f.write(fixture_junit(cases))
        with open(inventory, "w", encoding="utf-8") as f:
            f.writelines(f"s3tests/functional/test_s3.py::{n}\n" for n, _ in cases)
        with open(expected, "w", encoding="utf-8") as f:
            f.write(LIST_HEAD + f"s3tests/functional/test_s3.py::test_a{SEP}acl\n"
                    + f"s3tests/functional/test_s3.py::test_b{SEP}sigv2\n"
                    + f"s3tests/functional/test_s3.py::test_c{SEP}acl\n")
        got = run(junit, expected, inventory, "1", True, io.StringIO())
        with open(expected, encoding="utf-8") as f:
            text = f.read()
        want = (LIST_HEAD + f"s3tests/functional/test_s3.py::test_b{SEP}sigv2\n"
                + f"s3tests/functional/test_s3.py::test_c{SEP}acl\n"
                + f"s3tests/functional/test_s3.py::test_d{SEP}TODO\n")
        assert got == 0 and text == want, f"update: exit {got}\n{text}"
        print("ok update")
    for label, cases, collected, status in (
        ("pytest internal error with partial JUnit", base, ["test_a", "test_b", "test_c"], "3"),
        ("pytest interrupted", base, ["test_a", "test_b", "test_c"], "124"),
        ("pytest status missing or malformed", base, ["test_a", "test_b", "test_c"], "bad"),
        ("missing selected test", base, ["test_a", "test_b", "test_c", "test_missing"], "1"),
        ("unexpected test replaces selected test", base, ["test_a", "test_b", "test_missing"], "1"),
        ("empty run", [], [], "0"),
        ("complete fixture failure", [("test_a", "error")], ["test_a"], "1"),
        ("call plus teardown error", [("test_a", "fail"), ("test_a", "error")], ["test_a"], "1"),
        ("nominal success despite failures", base, ["test_a", "test_b", "test_c"], "0"),
    ):
        with tempfile.TemporaryDirectory() as d:
            junit = os.path.join(d, "junit.xml")
            expected = os.path.join(d, "expected.txt")
            inventory = os.path.join(d, "collected.txt")
            with open(junit, "w", encoding="utf-8") as f:
                f.write(fixture_junit(cases))
            with open(expected, "w", encoding="utf-8") as f:
                f.write(LIST_HEAD + f"s3tests/functional/test_s3.py::test_a{SEP}acl\n")
            with open(inventory, "w", encoding="utf-8") as f:
                f.writelines(f"s3tests/functional/test_s3.py::{n}\n" for n in collected)
            with open(expected, "rb") as f:
                before = f.read()
            buf = io.StringIO()
            got = run(junit, expected, inventory, status, True, buf)
            with open(expected, "rb") as f:
                after = f.read()
            assert got == 2 and before == after, f"{label}: exit {got}\n{buf.getvalue()}"
            print(f"ok {label}")

    class_junit = '<testcase classname="s3tests.functional.test_s3.TestGroup" name="test_case[a::b]"/>'
    with tempfile.TemporaryDirectory() as d:
        junit = os.path.join(d, "junit.xml")
        expected = os.path.join(d, "expected.txt")
        inventory = os.path.join(d, "collected.txt")
        with open(junit, "w", encoding="utf-8") as f:
            f.write(JUNIT_HEAD + class_junit + JUNIT_TAIL)
        with open(expected, "w", encoding="utf-8") as f:
            f.write(LIST_HEAD)
        with open(inventory, "w", encoding="utf-8") as f:
            f.write("s3tests/functional/test_s3.py::TestGroup::test_case[a::b]\n")
        buf = io.StringIO()
        assert run(junit, expected, inventory, "0", False, buf) == 0, buf.getvalue()
        print("ok pytest class and parameter node ID")

    print("PASS: compare.py self-test")
    return 0


def main(argv):
    if argv == ["--self-test"]:
        return self_test()
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("junit")
    parser.add_argument("expected")
    parser.add_argument("collected")
    parser.add_argument("pytest_exit")
    parser.add_argument("--update", action="store_true")
    args = parser.parse_args(argv)
    return run(args.junit, args.expected, args.collected, args.pytest_exit, args.update)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
