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
    for cmd in ('bash', 'timeout', 'dirname', 'basename', 'mkdir', 'date', 'cat', 'sed', 'sort', 'comm', 'awk', 'grep', 'tail', 'tr', 'wc'):
        (bin_dir / cmd).symlink_to(shutil.which(cmd))
    commands = {
        'aws': '[[ "$*" == "sts get-caller-identity --query Account --output text" ]] || exit 98\nprintf "000000000000\\n"',
        'tee': f'''{shutil.which('tee')} "$@"
if [[ "$SCENARIO" == logging && "$*" == '-a '*'.objects.log' ]]; then exit 1; fi
''',
        'cargo': '''
case "$*" in
    'test -p conformance --no-run '*)
        if [[ "$SCENARIO" == omitted_case ]]; then printf 'test not_selected ... ok\n'; fi
        exit 0 ;;
    'run --quiet -p conformance --example aws_sweep -- --min-age 0s') printf 'fixture sweep\\n'; exit 0 ;;
esac
[[ "$1 $2 $3 $4 $5" == 'test -p conformance --no-fail-fast --test' ]] || exit 98
if [[ "$6" == objects ]]; then
    case "$SCENARIO" in
        missing_summary) printf 'test named ... ok\ntest some::untracked ... FAILED\n'; exit 0 ;;
        omitted_case) printf 'test named ... ok\n\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out\n'; exit 0 ;;
        normal) printf 'test named ... ok\ntest not_selected ... ok\n\ntest result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out\n'; exit 0 ;;
        logging|timeout)
            printf 'test named ... ok\n\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out\n'
            [[ "$SCENARIO" != timeout ]] || exit 124
            exit 0 ;;
        infrastructure) printf 'test named ... ok\nerror: runner aborted\\n'; exit 101 ;;
        wrong_status) printf 'test named ... ok\n\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out\n'; exit 137 ;;
        wrong_count) printf 'test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out\ntest named ... ok\n'; exit 0 ;;
        pretty) [[ "$*" == *' --format pretty' || "$*" == *' --format=pretty' ]] || exit 98
            printf 'test named ... ok\ntest not_selected ... ok\n\ntest result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out\n'; exit 0 ;;
        terse) printf '.\n\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out\n'; exit 0 ;;
        unnamed) printf 'test named ... ok\ntest some::untracked ... FAILED\\n\\ntest result: FAILED. 1 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out\\n'; exit 101 ;;
        deadline) printf 'test named ... FAILED\\n\\nfailures:\\n\\n---- named stdout ----\\nAWS run deadline reached\\n\\ntest result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out\\n'; exit 101 ;;
        filter) case "$*" in
            *' --exact --skip not_selected named'|*' --exact --skip=not_selected named'|*' -- named') ;;
            *) exit 98 ;;
            esac
            printf 'test named ... ok\\n\\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out\\n'; exit 0 ;;
        continuation|substring_skip) case "$*" in
            *' --exact --skip not_selected'|*' --exact --skip=not_selected'|*' --skip not_selected --exact'|*' --skip not_sel') ;;
            *) exit 98 ;;
            esac
            printf 'test named ... ok\n\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out\n'; exit 0 ;;
    esac
fi
if [[ "$6" == website ]]; then
    case "$SCENARIO" in
        lane_b) printf 'test named ... ok\nrunner killed\n'; exit 137 ;;
        logging|timeout|missing_summary|infrastructure|wrong_status|wrong_count)
            printf 'test not_selected ... ok\n\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out\n'; exit 0 ;;
    esac
fi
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
        ('logging', 'objects (tee exit 1)'), ('wrong_status', 'objects (exit 137)'), ('wrong_count', 'objects (exit 0)'),
        ('continuation', 'objects: 1'), ('substring_skip', 'objects: 1'),
        ('pretty', '## passed (2)'), ('terse', 'pretty'),
        ('missing_format', '--format requires a value'), ('duplicate_format', '--format may only be specified once'),
        ('no_capture_env', 'RUST_TEST_NOCAPTURE is incompatible'),
    ):
        env = {'PATH': str(bin_dir), 'SCENARIO': scenario, 'CONFORMANCE_TARGET': 'aws', 'AWS_REGION': 'test-1',
               'CONFORMANCE_ALLOW_NO_BOUNDARY': '1'}
        if scenario == 'no_capture_env':
            env['RUST_TEST_NOCAPTURE'] = '1'
        invalid_output = scenario in {'terse', 'missing_format', 'duplicate_format', 'no_capture_env'}
        arg_sets = {
            'filter': [('--exact', '--skip', 'not_selected', 'named'), ('--exact', '--skip=not_selected', 'named'), ('--', 'named')],
            'omitted_case': [(), ('--format', 'pretty')],
            'empty_filter': [('--exact', 'typo')],
            'list_only': [('--list',)],
            'continuation': [('--exact', '--skip', 'not_selected'), ('--exact', '--skip=not_selected'), ('--skip', 'not_selected', '--exact')],
            'substring_skip': [('--skip', 'not_sel')],
            'pretty': [('--format', 'pretty'), ('--format=pretty',)],
            'terse': [('--quiet',), ('-q',), ('-qh',), ('--format', 'terse'), ('--format=terse',), ('--format=json',),
                      ('--format=junit',), ('--color=always',), ('--report-time',), ('--nocapture',), ('--no-capture',)],
            'missing_format': [('--format',)],
            'duplicate_format': [('--format', 'pretty', '--format=pretty')],
        }.get(scenario, [()])
        for args in arg_sets:
            shutil.rmtree(root / 'dist', ignore_errors=True)
            result = subprocess.run(['/usr/bin/bash', str(root / 'scripts/aws-verify.sh'), '--i-accept-the-cost', *args],
                                    cwd=root, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            want = 2 if invalid_output else 0 if scenario in {'filter', 'normal', 'continuation', 'substring_skip', 'pretty'} else 1
            assert result.returncode == want, (scenario, args, result.returncode, result.stdout[-2000:])
            assert marker in result.stdout, (scenario, args, marker, result.stdout[-2000:])
            skip_files = list((root / 'dist/aws-verify').glob('*.skip'))
            if scenario in {'missing_summary', 'infrastructure', 'wrong_status', 'wrong_count', 'logging', 'timeout', 'lane_b'}:
                passed_lines = '## passed (0)\n' if scenario == 'lane_b' else '## passed (1)\n  not_selected\n'
                not_run_lines = '## not run (2)\n  named\n  not_selected\n' if scenario == 'lane_b' else '## not run (1)\n  named\n'
                assert passed_lines in result.stdout and not_run_lines in result.stdout, (scenario, result.stdout[-2000:])
                assert '## failed outside conformance/cases.toml (0)' in result.stdout
                expected_skips = [] if scenario == 'lane_b' else ['--skip', 'not_selected']
                assert len(skip_files) == 1 and skip_files[0].read_text().split() == expected_skips, scenario
                raw_log, = (root / 'dist/aws-verify').glob('*T*Z.log')
                assert 'test named ... ok' in raw_log.read_text()
            if scenario in {'filter', 'empty_filter', 'list_only', 'substring_skip'}:
                assert 'continue with what did not pass:' not in result.stdout and not skip_files, (args, result.stdout[-2000:])
            if scenario == 'continuation':
                assert 'continue with what did not pass:' in result.stdout
                assert len(skip_files) == 1 and skip_files[0].read_text().split() == ['--skip', 'named', '--skip', 'not_selected']
            if invalid_output:
                assert 'account 000000000000' not in result.stdout and not (root / 'dist').exists(), (args, result.stdout)
            if scenario == 'unnamed':
                assert '## failed outside conformance/cases.toml (1)\n  some::untracked\n' in result.stdout
                assert '## passed (1)\n  named\n' in result.stdout
                assert len(skip_files) == 1 and skip_files[0].read_text().split() == ['--skip', 'named']
            if scenario == 'deadline':
                assert '## failed (0)' in result.stdout
            if scenario == 'timeout':
                assert '=== cors ended' in result.stdout and 'fixture sweep' in result.stdout
            print(f'ok {scenario} {args}')
