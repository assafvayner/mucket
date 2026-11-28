"""Compare a Ceph s3-tests JUnit file with the tracked expected-failures list.

    compare.py JUNIT EXPECTED [--interrupted] [--update]
    compare.py --self-test

Stdlib only; run with `python -I`. Prints counts, then the unexpected failures (failed or errored,
not listed), the unexpected passes (listed, passed) and the tests not run (listed, absent from the
JUnit file). Exit 0 when all three lists are empty, 2 when only "not run" is non-empty and the run
was interrupted, 1 otherwise. `--update` rewrites EXPECTED: its leading `#` lines stay, lines of
tests that still fail keep their tag, new failures get `# TODO`, and tests not run are kept only
when the run was interrupted; the report is then printed again and the exit code is that of a
comparison with the new list.
"""

import os
import sys
import tempfile
import xml.etree.ElementTree as ET

SEP = "  # "


def node_id(case):
    return case.get("classname", "").replace(".", "/") + ".py::" + case.get("name", "")


def read_junit(path):
    """Returns {nodeid: "passed" | "failed" | "skipped"}; an <error> is a failure."""
    results = {}
    for case in ET.parse(path).getroot().iter("testcase"):
        tags = {child.tag for child in case}
        if tags & {"failure", "error"}:
            outcome = "failed"
        elif "skipped" in tags:
            outcome = "skipped"
        else:
            outcome = "passed"
        nid = node_id(case)
        if results.get(nid) != "failed":
            results[nid] = outcome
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


def exit_code(unexpected_failures, unexpected_passes, not_run, interrupted):
    if unexpected_failures or unexpected_passes:
        return 1
    if not_run:
        return 2 if interrupted else 1
    return 0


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


def updated(results, expected, interrupted):
    out = {n: expected.get(n, "TODO") for n, o in results.items() if o == "failed"}
    if interrupted:
        out.update({n: t for n, t in expected.items() if n not in results})
    return out


def write_expected(path, header, entries):
    with open(path, "w", encoding="utf-8") as f:
        for line in header:
            f.write(line + "\n")
        for nid in sorted(entries):
            f.write(f"{nid}{SEP}{entries[nid]}\n")


def run(junit, expected_path, interrupted, update, out=sys.stdout):
    results = read_junit(junit)
    header, expected = read_expected(expected_path)
    lists = compare(results, expected)
    report(results, expected, lists, out)
    if update:
        expected = updated(results, expected, interrupted)
        write_expected(expected_path, header, expected)
        print(f"updated {expected_path}: {len(expected)} lines", file=out)
        lists = compare(results, expected)
        report(results, expected, lists, out)
    return exit_code(*lists, interrupted)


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

    def check(label, cases, listed, want, interrupted=False, contains=None):
        with tempfile.TemporaryDirectory() as d:
            junit = os.path.join(d, "junit.xml")
            expected = os.path.join(d, "expected.txt")
            with open(junit, "w", encoding="utf-8") as f:
                f.write(fixture_junit(cases))
            with open(expected, "w", encoding="utf-8") as f:
                f.write(LIST_HEAD + "".join(f"s3tests/functional/test_s3.py::{n}{SEP}acl\n" for n in listed))
            buf = io.StringIO()
            got = run(junit, expected, interrupted, False, buf)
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
    check("listed test absent, interrupted", base, ["test_b", "test_z"], 2, interrupted=True,
          contains="not run: 1\n  s3tests/functional/test_s3.py::test_z\n")
    check("listed test absent, not interrupted", base, ["test_b", "test_z"], 1)
    check("error is a failure", base + [("test_e", "error")], ["test_b", "test_e"], 0)
    check("error not listed", base + [("test_e", "error")], ["test_b"], 1,
          contains="  s3tests/functional/test_s3.py::test_e\n")
    check("skipped is neither", base, ["test_b", "test_c"], 0, contains="unexpected passes: 0\nnot run: 0\n")
    check("skipped unlisted", base, ["test_b"], 0, contains="skipped=1")

    with tempfile.TemporaryDirectory() as d:
        junit = os.path.join(d, "junit.xml")
        expected = os.path.join(d, "expected.txt")
        with open(junit, "w", encoding="utf-8") as f:
            f.write(fixture_junit(base + [("test_d", "fail"), ("test_e", "error")]))
        with open(expected, "w", encoding="utf-8") as f:
            f.write(LIST_HEAD + f"s3tests/functional/test_s3.py::test_a{SEP}acl\n"
                    + f"s3tests/functional/test_s3.py::test_b{SEP}sigv2\n")
        got = run(junit, expected, False, True, io.StringIO())
        with open(expected, encoding="utf-8") as f:
            text = f.read()
        want = (LIST_HEAD + f"s3tests/functional/test_s3.py::test_b{SEP}sigv2\n"
                + f"s3tests/functional/test_s3.py::test_d{SEP}TODO\n"
                + f"s3tests/functional/test_s3.py::test_e{SEP}TODO\n")
        assert got == 0 and text == want, f"update: exit {got}\n{text}"
        print("ok update")
    print("PASS: compare.py self-test")
    return 0


def main(argv):
    if argv == ["--self-test"]:
        return self_test()
    flags = {a for a in argv if a.startswith("--")}
    paths = [a for a in argv if not a.startswith("--")]
    if len(paths) != 2 or flags - {"--interrupted", "--update"}:
        print(__doc__.strip().splitlines()[2], file=sys.stderr)
        return 1
    return run(paths[0], paths[1], "--interrupted" in flags, "--update" in flags)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
