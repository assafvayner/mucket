use std::collections::BTreeSet;
use std::path::Path;

use conformance::deviations;
use mucket_s3::{OP_TABLE, Support};
use serde::Deserialize;

#[test]
fn every_supported_operation_has_a_case() {
    let covered: BTreeSet<String> = conformance::cases()
        .values()
        .flat_map(|c| c.ops.clone())
        .collect();
    for (op, s) in OP_TABLE {
        if matches!(s, Support::Implemented | Support::Stubbed) {
            assert!(covered.contains(*op), "{op} has no conformance case");
        }
    }
}

#[test]
fn cases_reference_only_known_operations() {
    let known: BTreeSet<&str> = OP_TABLE.iter().map(|(op, _)| *op).collect();
    let unknown: Vec<String> = conformance::cases()
        .into_iter()
        .flat_map(|(name, c)| c.ops.into_iter().map(move |op| (name.clone(), op)))
        .filter(|(_, op)| !known.contains(op.as_str()))
        .map(|(name, op)| format!("{name}: {op}"))
        .collect();
    assert!(
        unknown.is_empty(),
        "cases.toml names operations missing from OP_TABLE: {unknown:?}"
    );
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct AwsRun {
    date: String,
    region: String,
    identity: String,
    harness_commit: String,
    tests_passed: usize,
    tests_failed: usize,
    passed: Vec<String>,
}

/// Test functions renamed since a recorded run; each maps to its current name.
const RENAMED_TESTS: [(&str, &str); 4] = [
    (
        "date_header_times_sts_and_iam_requests",
        "date_header_is_an_incomplete_signature_on_sts_and_iam",
    ),
    (
        "dot_segment_keys_probe",
        "dot_segment_keys_are_stored_as_sent",
    ),
    (
        "unsupported_checksum_algorithms_are_501",
        "extra_checksum_algorithms_on_put_object",
    ),
    (
        "no_case_is_marked_verified_yet",
        "every_verified_case_passed_a_recorded_aws_run",
    ),
];

/// Mucket-only `*_current_behavior` tests removed since a recorded run, once Mucket did what AWS
/// does.
const RETIRED_TESTS: [&str; 10] = [
    "anonymous_signed_chunk_upload_current_behavior",
    "anonymous_streaming_upload_current_behavior",
    "complete_if_none_match_after_delete_current_behavior",
    "cors_error_has_bucket_name_current_behavior",
    "form_data_post_to_object_url_current_behavior",
    "invalid_conditional_date_current_behavior",
    "repeated_meta_header_current_behavior",
    "stub_config_errors_current_behavior",
    "unquoted_if_match_list_current_behavior",
    "unusable_ranges_current_behavior",
];

fn aws_runs() -> Vec<(String, AwsRun)> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("aws-runs");
    let mut runs = Vec::new();
    for entry in std::fs::read_dir(&dir).unwrap_or_else(|e| panic!("{}: {e}", dir.display())) {
        let path = entry.expect("directory entry").path();
        if path.extension().is_some_and(|e| e == "toml") {
            let text = std::fs::read_to_string(&path)
                .unwrap_or_else(|e| panic!("{}: {e}", path.display()));
            let run: AwsRun =
                toml::from_str(&text).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
            runs.push((path.display().to_string(), run));
        }
    }
    runs.sort_by(|a, b| a.0.cmp(&b.0));
    runs
}

fn conformance_test_fns() -> BTreeSet<String> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests");
    let mut names = BTreeSet::new();
    for entry in std::fs::read_dir(&dir).unwrap_or_else(|e| panic!("{}: {e}", dir.display())) {
        let path = entry.expect("directory entry").path();
        if path.extension().is_none_or(|e| e != "rs") {
            continue;
        }
        let text =
            std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
        let mut lines = text.lines();
        while let Some(line) = lines.next() {
            if line != "#[test]" && !line.starts_with("#[tokio::test") {
                continue;
            }
            let name = lines
                .next()
                .and_then(|l| l.trim_start_matches("async ").strip_prefix("fn "))
                .and_then(|l| l.split_once('('))
                .map(|(name, _)| name.to_owned())
                .unwrap_or_else(|| {
                    panic!("{}: a test attribute not followed by fn", path.display())
                });
            names.insert(name);
        }
    }
    names
}

#[test]
fn every_verified_case_passed_a_recorded_aws_run() {
    let runs = aws_runs();
    assert!(!runs.is_empty(), "conformance/aws-runs holds no run record");
    let cases = conformance::cases();
    let fns = conformance_test_fns();
    let mut recorded = BTreeSet::new();
    for (path, run) in &runs {
        let file = Path::new(path)
            .file_name()
            .and_then(|f| f.to_str())
            .unwrap_or_default();
        assert!(
            file.starts_with(&format!("{}-", run.date)),
            "{path}: the file name does not start with the run's date"
        );
        assert!(
            !run.region.is_empty() && !run.identity.is_empty() && !run.harness_commit.is_empty(),
            "{path}: empty header field"
        );
        assert_eq!(
            run.tests_passed,
            run.passed.len(),
            "{path}: tests_passed differs from passed ({} tests ran)",
            run.tests_passed + run.tests_failed
        );
        let mut sorted = run.passed.clone();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(
            run.passed, sorted,
            "{path}: passed is not sorted and unique"
        );
        for name in run
            .passed
            .iter()
            .filter(|n| !RETIRED_TESTS.contains(&n.as_str()))
        {
            let current = RENAMED_TESTS
                .iter()
                .find(|(old, _)| old == name)
                .map_or(name.as_str(), |(_, new)| new);
            assert!(
                cases.contains_key(current) || fns.contains(current),
                "{path}: {name} is neither a conformance case nor a test fn"
            );
        }
        recorded.extend(run.passed.iter().cloned());
    }
    for name in RETIRED_TESTS {
        assert!(
            !cases.contains_key(name) && !fns.contains(name),
            "retired test {name} is a current case or test fn"
        );
        assert!(
            recorded.contains(name),
            "retired test {name} passed no recorded AWS run"
        );
    }
    let unrecorded: Vec<&String> = cases
        .iter()
        .filter(|(name, c)| c.verified && !recorded.contains(*name))
        .map(|(name, _)| name)
        .collect();
    assert!(
        unrecorded.is_empty(),
        "verified cases that passed no recorded AWS run: {unrecorded:?}"
    );
}

#[test]
fn deviations_md_is_current() {
    let generated = deviations::current();
    let path = deviations::path();
    if std::env::var_os("REGEN_DEVIATIONS").is_some_and(|v| v == "1") {
        deviations::write_current().expect("write DEVIATIONS.md");
        return;
    }
    let committed = std::fs::read_to_string(&path).unwrap_or_default();
    if committed == generated {
        return;
    }
    let mismatch = committed
        .lines()
        .zip(generated.lines())
        .position(|(a, b)| a != b)
        .unwrap_or_else(|| committed.lines().count().min(generated.lines().count()));
    panic!(
        "DEVIATIONS.md is stale: run REGEN_DEVIATIONS=1 cargo test -p conformance --test coverage deviations_md_is_current (first difference at line {}: committed {:?}, generated {:?})",
        mismatch + 1,
        committed.lines().nth(mismatch),
        generated.lines().nth(mismatch),
    );
}

#[test]
fn deviation_sentences_are_consistent() {
    if let Err(e) = deviations::deviation_index(&conformance::cases()) {
        panic!("{e}");
    }
}

#[test]
fn every_spec_deviation_is_listed() {
    let spec = include_str!("../../docs/superpowers/specs/2026-11-27-mucket-design.md");
    let (_, after) = spec
        .split_once("Known deviations at design time:")
        .expect("spec has a known-deviations list");
    let numbers: BTreeSet<u32> = after
        .lines()
        .take_while(|l| !l.starts_with("## "))
        .filter_map(|l| {
            let (n, _) = l.split_once(". ")?;
            n.parse().ok()
        })
        .collect();
    assert!(!numbers.is_empty(), "spec known-deviations list is empty");
    let design = deviations::design_deviations();
    let index = deviations::deviation_index(&conformance::cases()).expect("consistent sentences");
    for n in &numbers {
        let ids = design
            .spec_items
            .get(&n.to_string())
            .unwrap_or_else(|| panic!("spec deviation {n} has no [spec_items] entry"));
        assert!(!ids.is_empty(), "spec deviation {n} maps to no id");
        for id in ids {
            assert!(
                index.contains_key(id)
                    || design.design.contains_key(id)
                    || design.relaxation.contains_key(id),
                "spec deviation {n} names unknown id {id}"
            );
        }
    }
    let extra: Vec<&String> = design
        .spec_items
        .keys()
        .filter(|k| k.parse().map_or(true, |n: u32| !numbers.contains(&n)))
        .collect();
    assert!(
        extra.is_empty(),
        "[spec_items] has numbers the spec does not: {extra:?}"
    );
}

#[test]
fn shipped_config_relaxations_are_listed() {
    let table: toml::Table = toml::from_str(include_str!("../../docker/mucket.toml"))
        .expect("docker/mucket.toml parses");
    let render = |v: &toml::Value| match v {
        toml::Value::String(s) => s.clone(),
        other => other.to_string(),
    };
    let design = deviations::design_deviations();
    for (id, r) in &design.relaxation {
        let shipped = table
            .get(&r.key)
            .unwrap_or_else(|| panic!("relaxation {id}: docker/mucket.toml has no {}", r.key));
        assert_eq!(render(shipped), r.shipped, "relaxation {id}");
    }
    const PLAIN: [&str; 6] = [
        "data_dir",
        "api_addr",
        "website_addr",
        "region",
        "fsync",
        "log_format",
    ];
    for key in table.keys() {
        assert!(
            PLAIN.contains(&key.as_str()) || design.relaxation.values().any(|r| &r.key == key),
            "docker/mucket.toml sets {key}, which no relaxation in design-deviations.toml lists"
        );
    }
}

#[test]
fn readme_points_to_deviations_md() {
    let readme = include_str!("../../README.md");
    assert!(readme.contains("[DEVIATIONS.md](DEVIATIONS.md)"));
    let index = deviations::deviation_index(&conformance::cases()).expect("consistent sentences");
    for line in readme.lines() {
        for id in index.keys() {
            assert!(
                !line.starts_with(&format!("- `{id}`:")),
                "README.md lists deviation {id}; DEVIATIONS.md is the list"
            );
        }
        for (op, _) in OP_TABLE {
            assert!(
                line != format!("- {op}"),
                "README.md lists operation {op}; DEVIATIONS.md is the list"
            );
        }
    }
}

fn s3_tests_tag_ok(tag: &str) -> bool {
    let word = |s: &str, digits: bool| {
        !s.is_empty()
            && s.chars()
                .all(|c| c.is_ascii_lowercase() || c == '-' || (digits && c.is_ascii_digit()))
    };
    match tag.split_once(':') {
        None => ["acl", "multi-account", "sigv2", "rgw-specific"].contains(&tag),
        Some(("not-implemented", f)) => word(f, false),
        Some(("deviation" | "bug", id)) => word(id, true),
        Some(_) => false,
    }
}

fn s3_tests_node_ok(node: &str) -> bool {
    let Some(rest) = ["test_s3", "test_headers"]
        .iter()
        .find_map(|f| node.strip_prefix(&format!("s3tests/functional/{f}.py::")))
    else {
        return false;
    };
    let (name, param) = match rest.split_once('[') {
        Some((name, p)) => (name, Some(p)),
        None => (rest, None),
    };
    !name.is_empty()
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        && param.is_none_or(|p| p.len() > 1 && p.ends_with(']'))
}

#[test]
fn s3_tests_expected_failures_file_is_well_formed() {
    let list = include_str!("../s3-tests-expected-failures.txt");
    let script = include_str!("../../scripts/s3-tests.sh");
    let notes = include_str!("../../docs/notes.md");
    let mut lines = list.lines();

    let reference = lines
        .next()
        .and_then(|l| l.strip_prefix("# s3-tests "))
        .expect("line 1 is \"# s3-tests <ref>\"");
    assert!(
        reference.len() == 40
            && reference
                .chars()
                .all(|c| matches!(c, '0'..='9' | 'a'..='f')),
        "line 1 ref {reference:?} is not 40 hex"
    );
    assert!(
        script
            .lines()
            .any(|l| l == format!("S3TESTS_REF=\"${{S3TESTS_REF:-{reference}}}\"")),
        "scripts/s3-tests.sh does not default S3TESTS_REF to {reference}"
    );

    let markers = lines
        .next()
        .and_then(|l| l.strip_prefix("# markers: "))
        .expect("line 2 starts \"# markers: \"");
    let assigned = script
        .lines()
        .find_map(|l| l.strip_prefix("MARKERS='")?.strip_suffix('\''))
        .expect("scripts/s3-tests.sh assigns MARKERS='…'");
    assert_eq!(
        markers, assigned,
        "line 2 differs from the script's MARKERS"
    );

    let design = deviations::design_deviations();
    let index = deviations::deviation_index(&conformance::cases()).expect("consistent sentences");
    let entries: Vec<&str> = lines
        .skip_while(|l| l.starts_with("# deselected for time: "))
        .collect();
    let mut sorted = entries.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(entries, sorted, "entries are not sorted and unique");
    for line in entries {
        let (node, tag) = line
            .split_once("  # ")
            .unwrap_or_else(|| panic!("{line:?} is not \"<nodeid>  # <tag>\""));
        assert!(s3_tests_node_ok(node), "{line:?}: bad node id");
        assert!(s3_tests_tag_ok(tag), "{line:?}: bad tag");
        if let Some(id) = tag.strip_prefix("deviation:") {
            assert!(
                index.contains_key(id)
                    || design.design.contains_key(id)
                    || design.relaxation.contains_key(id),
                "{line:?}: unknown deviation {id}"
            );
        }
        if let Some(anchor) = tag.strip_prefix("bug:") {
            assert!(
                notes.lines().any(|l| l == format!("## s3-tests: {anchor}")),
                "{line:?}: docs/notes.md has no \"## s3-tests: {anchor}\""
            );
        }
    }
}

fn read_repo_file(path: &str) -> String {
    let full = Path::new(env!("CARGO_MANIFEST_DIR")).join("..").join(path);
    std::fs::read_to_string(&full).unwrap_or_else(|e| panic!("{}: {e}", full.display()))
}

fn conformance_variables(text: &str) -> BTreeSet<String> {
    let mut found = BTreeSet::new();
    let mut rest = text;
    while let Some(at) = rest.find("CONFORMANCE_") {
        let tail = &rest[at..];
        let len = tail
            .char_indices()
            .find(|(_, c)| !(c.is_ascii_uppercase() || *c == '_'))
            .map_or(tail.len(), |(i, _)| i);
        let name = tail[..len].trim_end_matches('_');
        if name.len() > "CONFORMANCE_".len() {
            found.insert(name.to_owned());
        }
        rest = &tail[len.max(1)..];
    }
    found
}

#[test]
fn runbook_documents_every_conformance_variable() {
    let runbook = read_repo_file("docs/aws-verification.md");
    let mut used = BTreeSet::new();
    for dir in ["conformance/src", "conformance/tests"] {
        let full = Path::new(env!("CARGO_MANIFEST_DIR")).join("..").join(dir);
        for entry in std::fs::read_dir(&full).unwrap_or_else(|e| panic!("{dir}: {e}")) {
            let path = entry.expect("directory entry").path();
            if path.extension().is_some_and(|e| e == "rs") {
                let text = std::fs::read_to_string(&path)
                    .unwrap_or_else(|e| panic!("{}: {e}", path.display()));
                used.extend(conformance_variables(&text));
            }
        }
    }
    assert!(used.contains("CONFORMANCE_TARGET"), "{used:?}");
    for name in used {
        assert!(
            runbook.contains(&format!("`{name}`")),
            "docs/aws-verification.md does not document `{name}`"
        );
    }
}

#[test]
fn runbook_cost_counts_every_case() {
    let runbook = read_repo_file("docs/aws-verification.md");
    let line = runbook
        .lines()
        .find(|l| l.starts_with("- Requests: "))
        .expect("runbook cost line");
    let count = conformance::cases().len();
    let requests = count * 30;
    let expected = format!(
        "- Requests: {count} cases (`DEVIATIONS.md`, \"Conformance cases\") × about 30 requests ≈ {},{:03} ",
        requests / 1000,
        requests % 1000
    );
    assert!(line.starts_with(&expected), "{line}\nexpected: {expected}");
}

fn spec_iam_actions() -> BTreeSet<String> {
    let spec = read_repo_file("docs/superpowers/specs/2026-11-27-mucket-design.md");
    let (_, section) = spec
        .split_once("### IAM API subset")
        .expect("spec has an IAM API subset section");
    let line = section
        .lines()
        .find(|l| l.starts_with("`CreateUser`"))
        .expect("spec lists the IAM actions");
    let actions: BTreeSet<String> = line
        .split('`')
        .skip(1)
        .step_by(2)
        .map(|a| format!("iam:{a}"))
        .collect();
    assert_eq!(actions.len(), 19, "{actions:?}");
    actions
}

fn as_strings(value: &serde_json::Value) -> Vec<String> {
    match value {
        serde_json::Value::String(s) => vec![s.clone()],
        serde_json::Value::Array(items) => items
            .iter()
            .map(|v| v.as_str().expect("a string").to_owned())
            .collect(),
        other => panic!("not a string or a list: {other}"),
    }
}

/// Whether IAM action pattern `pattern` (`*` matches any run of characters) matches `action`.
fn action_matches(pattern: &str, action: &str) -> bool {
    let (pattern, action) = (pattern.to_ascii_lowercase(), action.to_ascii_lowercase());
    let mut parts = pattern.split('*');
    let first = parts.next().unwrap_or_default();
    let Some(mut rest) = action.strip_prefix(first) else {
        return false;
    };
    let parts: Vec<&str> = parts.collect();
    let Some((last, middle)) = parts.split_last() else {
        return rest.is_empty();
    };
    for part in middle {
        match rest.find(part) {
            Some(at) => rest = &rest[at + part.len()..],
            None => return false,
        }
    }
    rest.ends_with(last)
}

/// The `n`th (0-based) ```json block of the runbook, parsed.
fn runbook_json_block(runbook: &str, n: usize) -> serde_json::Value {
    let block = runbook
        .split("```json\n")
        .nth(n + 1)
        .unwrap_or_else(|| panic!("the runbook has json block {n}"));
    let (block, _) = block.split_once("\n```").expect("the json block is closed");
    serde_json::from_str(block).unwrap_or_else(|e| panic!("json block {n}: {e}"))
}

const IP_FORM_BUCKET: &str = "arn:aws:s3:::192.0.2.157";

const BOUNDARY_SUFFIX: &str = ":policy/mucket-boundary";

/// IAM writes that grant power to a principal: an Allow that covers one must require the
/// principal's permissions boundary.
const BOUNDED_WRITES: [&str; 7] = [
    "iam:CreateUser",
    "iam:CreateRole",
    "iam:PutUserPolicy",
    "iam:PutRolePolicy",
    "iam:AttachUserPolicy",
    "iam:AttachRolePolicy",
    "iam:UpdateAssumeRolePolicy",
];

const BOUNDARY_ACTIONS: [&str; 4] = [
    "iam:PutUserPermissionsBoundary",
    "iam:PutRolePermissionsBoundary",
    "iam:DeleteUserPermissionsBoundary",
    "iam:DeleteRolePermissionsBoundary",
];

#[test]
fn runbook_policy_is_json_and_scoped() {
    let runbook = read_repo_file("docs/aws-verification.md");
    let policy = runbook_json_block(&runbook, 0);
    let global: BTreeSet<&str> = [
        "s3:ListAllMyBuckets",
        "iam:ListUsers",
        "iam:ListRoles",
        "sts:GetCallerIdentity",
        "sts:GetSessionToken",
    ]
    .into();
    let scoped = [
        "arn:aws:s3:::mucket-",
        "arn:aws:iam::*:user/mucket-u-",
        "arn:aws:iam::*:role/mucket-r-",
    ];
    let mut actions = BTreeSet::new();
    let mut denied = BTreeSet::new();
    let statements = policy["Statement"].as_array().expect("Statement is a list");
    assert!(!statements.is_empty());
    for statement in statements {
        let these = as_strings(&statement["Action"]);
        if statement["Effect"] == "Deny" {
            if as_strings(&statement["Resource"]) == ["*"] {
                denied.extend(these);
            }
            continue;
        }
        assert_eq!(statement["Effect"], "Allow", "{statement}");
        if these
            .iter()
            .any(|p| BOUNDED_WRITES.iter().any(|a| action_matches(p, a)))
        {
            let boundary = &statement["Condition"]["StringEquals"]["iam:PermissionsBoundary"];
            assert!(
                boundary
                    .as_str()
                    .is_some_and(|arn| arn.ends_with(BOUNDARY_SUFFIX)),
                "IAM write without the mucket-boundary condition: {statement}"
            );
        }
        for resource in as_strings(&statement["Resource"]) {
            if resource == "*" {
                for action in &these {
                    assert!(global.contains(action.as_str()), "{action} on *");
                }
            } else if resource == IP_FORM_BUCKET {
                assert_eq!(
                    these,
                    ["s3:CreateBucket", "s3:DeleteBucket"],
                    "{IP_FORM_BUCKET} is allowed only for s3:CreateBucket and s3:DeleteBucket, so \
                     that buckets::invalid_names reaches S3's name validation (an IP-form name is \
                     refused after authorization) and can delete the bucket should S3 create it"
                );
            } else {
                assert!(
                    scoped.iter().any(|p| resource.starts_with(p)),
                    "{resource} is not scoped to test resources"
                );
            }
        }
        actions.extend(these);
    }
    for action in spec_iam_actions() {
        assert!(actions.contains(&action), "{action} is missing");
    }
    for action in BOUNDARY_ACTIONS {
        assert!(
            denied.iter().any(|p| action_matches(p, action)),
            "{action} is not denied on *"
        );
    }
}

#[test]
fn runbook_boundary_is_scoped_and_grants_no_iam() {
    let runbook = read_repo_file("docs/aws-verification.md");
    let boundary = runbook_json_block(&runbook, 1);
    let global: BTreeSet<&str> = [
        "s3:ListAllMyBuckets",
        "sts:GetCallerIdentity",
        "sts:GetSessionToken",
    ]
    .into();
    let statements = boundary["Statement"]
        .as_array()
        .expect("Statement is a list");
    assert!(!statements.is_empty());
    for statement in statements {
        assert_eq!(statement["Effect"], "Allow", "{statement}");
        let these = as_strings(&statement["Action"]);
        for action in &these {
            assert!(
                !action.to_ascii_lowercase().starts_with("iam:") && action != "*",
                "the boundary grants {action}"
            );
        }
        for resource in as_strings(&statement["Resource"]) {
            for action in &these {
                if resource == "*" {
                    assert!(global.contains(action.as_str()), "{action} on *");
                } else if action.starts_with("s3:") {
                    assert!(
                        resource.starts_with("arn:aws:s3:::mucket-"),
                        "{action} on {resource}"
                    );
                } else {
                    assert_eq!(action, "sts:AssumeRole", "{action} on {resource}");
                    assert!(
                        resource.starts_with("arn:aws:iam::*:role/mucket-r-"),
                        "{action} on {resource}"
                    );
                }
            }
        }
    }
}

#[test]
fn action_patterns_match_as_globs() {
    assert!(action_matches("*", "iam:PutUserPolicy"));
    assert!(action_matches("iam:*", "iam:CreateUser"));
    assert!(action_matches("iam:Put*Policy", "iam:PutRolePolicy"));
    assert!(action_matches("iam:create*", "iam:CreateRole"));
    assert!(!action_matches("iam:Get*", "iam:PutUserPolicy"));
    assert!(!action_matches("iam:CreateAccessKey", "iam:CreateUser"));
}
