//! Cross-worker identity is derived once from the deployed bytes and public
//! interface. Worker-local UUIDs and configuration secrets stay out of it.
use crate::{
    guest::{Abi, Guest, sha256_hex},
    scheduler::Spec,
};
use serde::Serialize;

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct Build {
    pub sha256: String,
    pub contract_sha256: String,
}

impl Build {
    pub fn new(bytes: &[u8], abi: Abi, schema: Option<&serde_json::Value>, spec: &Spec) -> Self {
        // Sort object keys even if a dependency enables preserve_order. WIT
        // fields are arrays whose order must survive canonicalization.
        let mut contract = serde_json::json!([
            "was-contract-v1",
            Guest::abi_name(abi),
            schema,
            spec.stateful,
            spec.period_us.is_some()
        ]);
        contract.sort_all_objects();
        Self {
            sha256: sha256_hex(bytes),
            contract_sha256: sha256_hex(contract.to_string().as_bytes()),
        }
    }
}

// Use a distinct path segment so an older worker cannot ignore a pin.
// The borrowed pieces live only until the registry snapshot is checked.
pub(crate) struct Pin<'a> {
    digest: &'a str,
    contract: Option<&'a str>,
}

impl<'a> Pin<'a> {
    pub fn parse(token: &'a str) -> Result<Self, crate::Error> {
        fn valid(s: &str) -> bool {
            s.len() == 64
                && s.bytes()
                    .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
        }
        let (digest, contract) = match token.split_once('.') {
            Some((digest, contract)) => (digest, Some(contract)),
            None => (token, None),
        };
        if !valid(digest) || contract.is_some_and(|c| !valid(c)) {
            return Err((
                axum::http::StatusCode::BAD_REQUEST,
                "invalid build selector",
            ));
        }
        Ok(Self { digest, contract })
    }

    pub fn matches(&self, build: &Build) -> bool {
        self.digest == build.sha256 && self.contract.is_none_or(|c| c == build.contract_sha256)
    }
}
