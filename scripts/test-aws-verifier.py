"""Exercise AWS verifier outcomes with local command stubs; no cloud calls."""

import os
import pathlib
import re
import shutil
import subprocess
import tempfile

repo = pathlib.Path(__file__).resolve().parents[1]
with tempfile.TemporaryDirectory() as tmp:
    root = pathlib.Path(tmp)
    (root / 'scripts').mkdir()
    source = repo / 'scripts/aws-verify.sh'
    shutil.copy(source, root / 'scripts')
    (root / 'conformance/tests').mkdir(parents=True)
    names = (' '.join(re.search(rf'{var}=\(([^)]+)\)', source.read_text())[1] for var in ('ORDER', 'LANE_B')) + ' authorization_matrix').split()
    for name in names:
        (root / 'conformance/tests' / f'{name}.rs').touch()
    (root / 'conformance/cases.toml').write_text('[named]\n[not_selected]\n')
    bin_dir = root / 'bin'
    bin_dir.mkdir()
    for cmd in ('bash', 'timeout', 'tee', 'dirname', 'basename', 'mkdir', 'date', 'cat', 'sed', 'sort', 'comm', 'awk', 'grep', 'tail', 'tr', 'wc'):
        (bin_dir / cmd).symlink_to(shutil.which(cmd))
    commands = {
        'aws': '[[ "$*" == "sts get-caller-identity --query Account --output text" ]] || exit 98\nprintf "000000000000\\n"',
        'cargo': '''
case "$*" in
    'test -p conformance --no-run '*) exit 0 ;;
    'run --quiet -p conformance --example aws_sweep -- --min-age 0s') printf 'fixture sweep\\n'; exit 0 ;;
esac
[[ "$1 $2 $3 $4 $5" == 'test -p conformance --no-fail-fast --test' ]] || exit 98
if [[ "$6" == objects ]]; then
    case "$SCENARIO" in
        missing_summary) printf 'test named ... ok\n'; exit 0 ;;
        omitted_case) printf 'test named ... ok\n\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out\n'; exit 0 ;;
        normal) printf 'test named ... ok\ntest not_selected ... ok\n\ntest result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out\n'; exit 0 ;;
        infrastructure) printf 'error: runner aborted\\n'; exit 101 ;;
        timeout) exit 124 ;;
        unnamed) printf 'test some::untracked ... FAILED\\n\\ntest result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out\\n'; exit 101 ;;
        deadline) printf 'test named ... FAILED\\n\\nfailures:\\n\\n---- named stdout ----\\nAWS run deadline reached\\n\\ntest result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out\\n'; exit 101 ;;
        filter) [[ "$*" == *' --exact --skip not_selected named' ]] || exit 98
            printf 'test named ... ok\\n\\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out\\n'; exit 0 ;;
    esac
fi
if [[ "$SCENARIO" == lane_b && "$6" == website ]]; then printf 'runner killed\\n'; exit 137; fi
printf 'test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out\\n'
''',
    }
    for name, script in commands.items():
        cmd = bin_dir / name
        cmd.write_text('#!/usr/bin/env bash\nset -eu\n' + script + '\n')
        cmd.chmod(0o755)
    for scenario, marker in (
        ('missing_summary', 'objects (exit 0)'), ('omitted_case', 'without a test filter'),
        ('empty_filter', 'no tests ran'), ('list_only', 'no tests ran'), ('normal', '## passed (2)'),
        ('infrastructure', 'objects (exit 101)'), ('filter', 'objects: 1'),
        ('unnamed', 'some::untracked'), ('deadline', 'not run (AWS run deadline reached) (1)'),
        ('lane_b', 'website (exit 137)'), ('timeout', 'box ended in objects'),
    ):
        shutil.rmtree(root / 'dist', ignore_errors=True)
        env = {'PATH': str(bin_dir), 'SCENARIO': scenario, 'CONFORMANCE_TARGET': 'aws', 'AWS_REGION': 'test-1',
               'CONFORMANCE_ALLOW_NO_BOUNDARY': '1'}
        args = {'filter': ['--exact', '--skip', 'not_selected', 'named'], 'empty_filter': ['--exact', 'typo'], 'list_only': ['--list']}.get(scenario, [])
        result = subprocess.run(['/usr/bin/bash', str(root / 'scripts/aws-verify.sh'), '--i-accept-the-cost', *args],
                                cwd=root, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        want = 0 if scenario in {'filter', 'normal'} else 1
        assert result.returncode == want, (scenario, result.returncode, result.stdout[-2000:])
        assert marker in result.stdout, (scenario, marker, result.stdout[-2000:])
        if scenario == 'unnamed':
            assert '## failed outside conformance/cases.toml (1)' in result.stdout
        if scenario == 'deadline':
            assert '## failed (0)' in result.stdout
        if scenario == 'timeout':
            assert '=== cors ended' in result.stdout and 'fixture sweep' in result.stdout
        print(f'ok {scenario}')
