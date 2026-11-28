//! Bucket default encryption: a label. Only the SSE-S3 rule is accepted; data is stored as sent.

use s3s::dto::{
    BlockedEncryptionTypes, EncryptionType, ServerSideEncryption, ServerSideEncryptionByDefault,
    ServerSideEncryptionConfiguration, ServerSideEncryptionRule,
};
use s3s::{S3Result, s3_error};
use serde::{Deserialize, Serialize};

const MALFORMED_XML: &str =
    "The XML you provided was not well-formed or did not validate against our published schema";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EncryptionConfig {
    pub bucket_key_enabled: bool,
}

impl EncryptionConfig {
    pub fn from_dto(dto: &ServerSideEncryptionConfiguration) -> S3Result<EncryptionConfig> {
        let [rule] = dto.rules.as_slice() else {
            return Err(s3_error!(MalformedXML, "{MALFORMED_XML}"));
        };
        if let Some(default) = &rule.apply_server_side_encryption_by_default {
            let algorithm = default.sse_algorithm.as_str();
            if default.kms_master_key_id.is_some() && algorithm == ServerSideEncryption::AES256 {
                return Err(s3_error!(
                    InvalidArgument,
                    "a KMSMasterKeyID is not applicable if the default sse algorithm is not aws:kms or aws:kms:dsse"
                ));
            }
            if algorithm != ServerSideEncryption::AES256 {
                return Err(s3_error!(
                    NotImplemented,
                    "SSEAlgorithm {algorithm} is not supported"
                ));
            }
        }
        if let Some(blocked) = &rule.blocked_encryption_types {
            let types = blocked.encryption_type.as_deref().unwrap_or_default();
            if types.is_empty() {
                return Err(s3_error!(
                    NotImplemented,
                    "BlockedEncryptionTypes without an EncryptionType is not supported"
                ));
            }
            if let Some(other) = types.iter().find(|t| t.as_str() != EncryptionType::SSE_C) {
                return Err(s3_error!(
                    NotImplemented,
                    "EncryptionType {} is not supported",
                    other.as_str()
                ));
            }
        }
        Ok(EncryptionConfig {
            bucket_key_enabled: rule.bucket_key_enabled.unwrap_or(false),
        })
    }

    pub fn to_dto(self) -> ServerSideEncryptionConfiguration {
        ServerSideEncryptionConfiguration {
            rules: vec![ServerSideEncryptionRule {
                apply_server_side_encryption_by_default: Some(ServerSideEncryptionByDefault {
                    kms_master_key_id: None,
                    sse_algorithm: ServerSideEncryption::from_static(ServerSideEncryption::AES256),
                }),
                blocked_encryption_types: Some(BlockedEncryptionTypes {
                    encryption_type: Some(vec![EncryptionType::from_static(EncryptionType::SSE_C)]),
                }),
                bucket_key_enabled: Some(self.bucket_key_enabled),
            }],
        }
    }

    pub fn to_json(self) -> String {
        serde_json::to_string(&self).expect("encryption configuration serializes")
    }

    pub fn from_json(text: &str) -> Result<EncryptionConfig, serde_json::Error> {
        serde_json::from_str(text)
    }
}

#[cfg(test)]
mod tests {
    use s3s::S3ErrorCode;

    use super::*;

    fn rule(
        algorithm: Option<&str>,
        key_id: Option<&str>,
        blocked: Option<&[&str]>,
        bucket_key: Option<bool>,
    ) -> ServerSideEncryptionRule {
        ServerSideEncryptionRule {
            apply_server_side_encryption_by_default: algorithm.map(|a| {
                ServerSideEncryptionByDefault {
                    kms_master_key_id: key_id.map(str::to_owned),
                    sse_algorithm: ServerSideEncryption::from(a.to_owned()),
                }
            }),
            blocked_encryption_types: blocked.map(|types| BlockedEncryptionTypes {
                encryption_type: Some(
                    types
                        .iter()
                        .map(|t| EncryptionType::from((*t).to_owned()))
                        .collect(),
                ),
            }),
            bucket_key_enabled: bucket_key,
        }
    }

    fn config(rules: Vec<ServerSideEncryptionRule>) -> ServerSideEncryptionConfiguration {
        ServerSideEncryptionConfiguration { rules }
    }

    #[test]
    fn from_dto_table() {
        let aes = || rule(Some("AES256"), None, None, None);
        let kms_key = "a KMSMasterKeyID is not applicable if the default sse algorithm is not aws:kms or aws:kms:dsse";
        let failures: Vec<(ServerSideEncryptionConfiguration, S3ErrorCode, &str)> = vec![
            (config(vec![]), S3ErrorCode::MalformedXML, MALFORMED_XML),
            (
                config(vec![aes(), aes()]),
                S3ErrorCode::MalformedXML,
                MALFORMED_XML,
            ),
            (
                config(vec![rule(Some("AES256"), Some("k"), None, None)]),
                S3ErrorCode::InvalidArgument,
                kms_key,
            ),
            (
                config(vec![rule(Some("aws:kms"), None, None, None)]),
                S3ErrorCode::NotImplemented,
                "SSEAlgorithm aws:kms is not supported",
            ),
            (
                config(vec![rule(Some("aws:kms:dsse"), Some("k"), None, None)]),
                S3ErrorCode::NotImplemented,
                "SSEAlgorithm aws:kms:dsse is not supported",
            ),
            (
                config(vec![rule(Some("aws:fsx"), None, None, None)]),
                S3ErrorCode::NotImplemented,
                "SSEAlgorithm aws:fsx is not supported",
            ),
            (
                config(vec![rule(Some("bogus"), None, None, None)]),
                S3ErrorCode::NotImplemented,
                "SSEAlgorithm bogus is not supported",
            ),
            (
                config(vec![rule(Some("AES256"), None, Some(&["NONE"]), None)]),
                S3ErrorCode::NotImplemented,
                "EncryptionType NONE is not supported",
            ),
            (
                config(vec![rule(None, None, Some(&["SSE-C", "NONE"]), None)]),
                S3ErrorCode::NotImplemented,
                "EncryptionType NONE is not supported",
            ),
            (
                config(vec![rule(None, None, Some(&[]), None)]),
                S3ErrorCode::NotImplemented,
                "BlockedEncryptionTypes without an EncryptionType is not supported",
            ),
        ];
        for (dto, code, message) in failures {
            let err = EncryptionConfig::from_dto(&dto).unwrap_err();
            assert_eq!(
                (err.code(), err.message()),
                (&code, Some(message)),
                "{dto:?}"
            );
        }
        let accepted = [
            (rule(None, None, Some(&["SSE-C"]), None), false),
            (aes(), false),
            (rule(Some("AES256"), None, None, Some(true)), true),
            (
                rule(Some("AES256"), None, Some(&["SSE-C"]), Some(false)),
                false,
            ),
        ];
        for (rule, flag) in accepted {
            assert_eq!(
                EncryptionConfig::from_dto(&config(vec![rule.clone()])).unwrap(),
                EncryptionConfig {
                    bucket_key_enabled: flag
                },
                "{rule:?}"
            );
        }
    }

    #[test]
    fn to_dto_is_the_default_rule() {
        for flag in [false, true] {
            let dto = EncryptionConfig {
                bucket_key_enabled: flag,
            }
            .to_dto();
            assert_eq!(
                dto,
                config(vec![rule(
                    Some("AES256"),
                    None,
                    Some(&["SSE-C"]),
                    Some(flag)
                )])
            );
        }
        assert!(!EncryptionConfig::default().bucket_key_enabled);
    }

    #[test]
    fn json_round_trip() {
        for flag in [false, true] {
            let config = EncryptionConfig {
                bucket_key_enabled: flag,
            };
            assert_eq!(
                EncryptionConfig::from_json(&config.to_json()).unwrap(),
                config
            );
        }
        assert_eq!(
            EncryptionConfig {
                bucket_key_enabled: true
            }
            .to_json(),
            r#"{"bucket_key_enabled":true}"#
        );
        assert!(EncryptionConfig::from_json("{").is_err());
        assert!(EncryptionConfig::from_json(r#"{"bucket_key_enabled":true,"x":1}"#).is_err());
        assert!(EncryptionConfig::from_json("{}").is_err());
    }
}
