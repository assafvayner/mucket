use std::collections::BTreeSet;

use bucketd_s3::{OP_TABLE, Support};

#[test]
fn every_implemented_operation_has_a_case() {
    let covered: BTreeSet<String> = conformance::cases()
        .values()
        .flat_map(|c| c.ops.clone())
        .collect();
    for (op, s) in OP_TABLE {
        if *s == Support::Implemented {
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

#[test]
fn no_case_is_marked_verified_yet() {
    let verified: Vec<String> = conformance::cases()
        .into_iter()
        .filter(|(_, c)| c.verified)
        .map(|(name, _)| name)
        .collect();
    assert!(
        verified.is_empty(),
        "no case may be verified before an AWS run: {verified:?}"
    );
}

#[test]
fn readme_lists_every_deviation() {
    let readme = include_str!("../../README.md");
    let missing: BTreeSet<String> = conformance::cases()
        .into_values()
        .filter_map(|c| c.deviation)
        .filter(|deviation| {
            let (id, sentence) = deviation
                .split_once(": ")
                .expect("deviation is \"id: sentence\"");
            !readme.contains(&format!("- `{id}`: {sentence}\n"))
        })
        .collect();
    assert!(
        missing.is_empty(),
        "README.md is missing deviations: {missing:?}"
    );
}
