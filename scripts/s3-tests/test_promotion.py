"""Exercise s3-tests.sh baseline promotion with offline runner artifacts."""

import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


class PromotionTests(unittest.TestCase):
    def test_only_complete_successful_comparison_promotes_baseline(self):
        script = Path(__file__).resolve().parents[1] / "s3-tests.sh"
        header = (script.parent.parent / "conformance/s3-tests-expected-failures.txt").read_text().splitlines()[:2]
        tracked = "\n".join(header) + "\n"
        candidate = tracked + "s3tests/functional/test_s3.py::test_candidate  # TODO\n"
        edit = "s3tests/functional/test_s3.py::test_intervening  # acl\n"
        ref = header[0].split()[-1]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "scripts").mkdir()
            (root / "conformance").mkdir()
            shutil.copyfile(script, root / "scripts/s3-tests.sh")
            baseline = root / "conformance/s3-tests-expected-failures.txt"
            bin_dir = root / "bin"
            bin_dir.mkdir()
            for name, source in {
                "git": r'''
case "$*" in
    'init --quiet '*) mkdir -p "$3" ;;
    '-C '*' rev-parse HEAD') printf '%s\n' "$S3TESTS_REF" ;;
    '-C '*' fetch --quiet '*|'-C '*' checkout --quiet FETCH_HEAD') : ;;
    *) exit 98 ;;
esac
''',
                "docker": r'''
case "$*" in
    'inspect --format '*) printf 'running healthy\n' ;;
    'image inspect '*|'network create '*|'volume create '*|'run --detach '*|\
        'inspect '*|'logs '*|'rm --force '*|'network rm '*|'volume rm '*) : ;;
    'run --name '*)
        out=$(find "$PWD/dist/s3-tests" -mindepth 1 -maxdepth 1 -type d)
        [[ -z "$PYTEST_EXIT" ]] || printf '%s\n' "$PYTEST_EXIT" >"$out/pytest.exit"
        printf '%s\n' "$COMPARE_EXIT" >"$out/compare.exit"
        printf 'counts: total=1 passed=0 failed=1 expected_failed=1 skipped=0 listed=1\n' >"$out/compare.txt"
        printf '%s' "$CANDIDATE" >"$out/expected-failures.txt"
        if [[ -n "$BASELINE_EDIT" ]]; then
            printf '%s' "$BASELINE_EDIT" >>conformance/s3-tests-expected-failures.txt
        fi
        ;;
    *) exit 98 ;;
esac
''',
            }.items():
                command = bin_dir / name
                command.write_text("#!/usr/bin/env bash\nset -euo pipefail\n" + source)
                command.chmod(0o755)

            for label, pytest_exit, compare_exit, status in (
                ("pytest internal error", "3", "0", 2),
                ("interrupted", "124", "0", 2),
                ("missing pytest status", "", "0", 2),
                ("incomplete inventory", "1", "2", 2),
                ("malformed comparison status", "1", "invalid", 2),
                ("comparison failed", "1", "1", 1),
                ("unchanged baseline", "1", "0", 0),
                ("intervening same-header edit", "1", "0", 2),
                ("different checkout", "1", "0", 2),
                ("different marker expression", "1", "0", 2),
            ):
                with self.subTest(label=label):
                    original = tracked if label != "different marker expression" else header[0] + "\n# markers: other\n"
                    baseline.write_text(original)
                    shutil.rmtree(root / "dist", ignore_errors=True)
                    baseline_edit = edit if label == "intervening same-header edit" else ""
                    env = dict(os.environ, PATH=f"{bin_dir}:{os.defpath}", MAX_MINUTES="30", UPDATE="1",
                               S3TESTS_REF="0" * 40 if label == "different checkout" else ref,
                               PYTEST_EXIT=pytest_exit, COMPARE_EXIT=compare_exit,
                               CANDIDATE=candidate, BASELINE_EDIT=baseline_edit)
                    with baseline.open() as before:
                        run = subprocess.run(["bash", "scripts/s3-tests.sh"], cwd=root, env=env, text=True,
                                             stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=15)
                        self.assertEqual(baseline.read_text(), original + baseline_edit if status else candidate)
                        self.assertEqual(run.returncode, status, run.stdout)
                        if not status:
                            self.assertEqual(before.read(), original)

            date = bin_dir / "date"
            date.write_text("#!/bin/sh\nif [ \"$1\" = +%s ]; then printf '1000\\n'; else printf 'fixture\\n'; fi\n")
            date.chmod(0o755)
            shutil.rmtree(root / "dist")
            (root / "dist/s3-tests/fixture").mkdir(parents=True)
            baseline.write_text("# tracked\n")
            env = dict(env, PYTEST_EXIT="1", COMPARE_EXIT="0")
            run = subprocess.run(["bash", "scripts/s3-tests.sh"], cwd=root, env=env, text=True,
                                 stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=15)
            self.assertEqual(run.returncode, 1, run.stdout)
            self.assertEqual(baseline.read_text(), "# tracked\n")


if __name__ == "__main__":
    unittest.main()
