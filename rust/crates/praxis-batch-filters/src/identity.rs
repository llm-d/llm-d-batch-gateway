//! Owners from the existing proxy-token boundary or Praxis's authenticated
//! identity extension. Policy mode never falls back to request headers.

use batch_gateway_core::{
    api::owner::{OwnerSource, Tenancy},
    error::{ErrorResponse, ErrorType, HttpError},
    owner::{OwnerComponent, StateOwner, validate_component},
};
use praxis_filter::AuthenticatedIdentity;
use serde::Deserialize;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PolicyIdentity {
    /// Stable trust-domain identifier. Also namespaces tenant keys.
    pub(crate) issuer: String,
    /// Verified custom claim; absent means use the authenticated subject.
    pub(crate) tenant_claim: Option<String>,
}

#[derive(Debug)]
pub(crate) enum OwnerResolver {
    Header(Tenancy),
    Policy(PolicyIdentity),
}

impl PolicyIdentity {
    pub(crate) fn validate(&self) -> Result<(), &'static str> {
        if StateOwner::from_trusted_parts("tenant", self.issuer.as_str(), "subject").is_err()
            || self.tenant_claim.as_ref().is_some_and(|name| {
                name.is_empty() || name.len() > 256 || name.chars().any(char::is_control)
            })
        {
            return Err(
                "policy_identity requires a valid issuer and a non-empty tenant_claim when specified",
            );
        }
        Ok(())
    }

    fn owner(&self, subject: &str, tenant: Option<&str>) -> Result<StateOwner, HttpError> {
        let tenant = tenant.ok_or_else(unauthorized)?;
        validate_component(OwnerComponent::Tenant, tenant).map_err(|_| unauthorized())?;
        // Length-prefixed trust domain avoids collisions across issuers and
        // ambiguous delimiters. Both API families must use the same mapping.
        let qualified = format!("{}:{}:{tenant}", self.issuer.len(), self.issuer);
        StateOwner::from_trusted_parts(qualified, self.issuer.as_str(), subject)
            .map_err(|_| unauthorized())
    }
}

impl OwnerResolver {
    /// The owner and whether the legacy default-tenant path was used.
    pub(crate) fn resolve_with_source(
        &self,
        headers: &[(&str, &[u8])],
        identity: Option<&AuthenticatedIdentity>,
    ) -> Result<(StateOwner, bool), HttpError> {
        match self {
            Self::Header(tenancy) => tenancy
                .resolve_with_source(headers)
                .map(|(owner, source)| (owner, source == OwnerSource::DefaultTenant)),
            Self::Policy(config) => {
                let identity = identity.ok_or_else(unauthorized)?;
                let tenant = match &config.tenant_claim {
                    Some(claim) => identity.custom_claims().get(claim).map(String::as_str),
                    None => Some(identity.subject_id()),
                };
                config
                    .owner(identity.subject_id(), tenant)
                    .map(|owner| (owner, false))
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn resolve(&self, headers: &[(&str, &[u8])]) -> Result<StateOwner, HttpError> {
        self.resolve_with_source(headers, None)
            .map(|(owner, _)| owner)
    }
}

fn unauthorized() -> HttpError {
    HttpError {
        status: 401,
        body: ErrorResponse::new(
            "A verified Praxis identity and tenant are required.",
            ErrorType::InvalidRequestError,
            None,
            None,
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::{OwnerResolver, PolicyIdentity};
    #[test]
    fn policy_identity_never_falls_back_to_headers_and_qualifies_tenants() {
        let config = PolicyIdentity {
            issuer: "issuer-a".into(),
            tenant_claim: Some("tenant".into()),
        };
        let resolver = OwnerResolver::Policy(config.clone());
        assert_eq!(
            resolver
                .resolve(&[("x-tenant-id", b"victim"), ("x-gateway-token", b"token")])
                .unwrap_err()
                .status,
            401
        );
        assert!(config.owner("subject", None).is_err());
        assert!(config.owner("subject", Some("")).is_err());
        assert!(config.owner("subject", Some("\ninvalid")).is_err());
        assert_eq!(
            config.owner("alice", Some("acme")).unwrap().tenant_id(),
            config.owner("bob", Some("acme")).unwrap().tenant_id()
        );
        let other = PolicyIdentity {
            issuer: "issuer-b".into(),
            ..config.clone()
        };
        assert_ne!(
            config.owner("alice", Some("acme")).unwrap().tenant_id(),
            other.owner("alice", Some("acme")).unwrap().tenant_id()
        );
    }
}
