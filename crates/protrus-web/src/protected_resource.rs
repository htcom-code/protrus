//! Protean's `McpProtectedResourceMetadataController`: OAuth 2.0 Protected Resource Metadata
//! (RFC 9728) at `/.well-known/oauth-protected-resource`, the MCP authorization discovery
//! surface. A host mounts it only when `mcp.authorization.resource` is set (design 17 §4.6).
use axum::{Json, Router, extract::State, routing::get};
use serde_json::{Map, Value, json};
use std::sync::{Arc, RwLock};

/// The metadata Java reads from `protean.mcp.authorization.*`: the resource is fixed at startup,
/// the three lists are LIVE and read on every request.
pub struct ProtectedResourceMetadata {
    resource: String,
    authorization_servers: RwLock<Vec<String>>,
    scopes_supported: RwLock<Vec<String>>,
    bearer_methods_supported: RwLock<Vec<String>>,
}

/// One of the three LIVE lists.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProtectedResourceList {
    AuthorizationServers,
    ScopesSupported,
    BearerMethodsSupported,
}

impl ProtectedResourceMetadata {
    pub fn new(resource: impl Into<String>) -> Self {
        Self {
            resource: resource.into(),
            authorization_servers: RwLock::default(),
            scopes_supported: RwLock::default(),
            // Java's `Authorization.bearerMethodsSupported` default.
            bearer_methods_supported: RwLock::new(vec!["header".into()]),
        }
    }

    fn list(&self, list: ProtectedResourceList) -> &RwLock<Vec<String>> {
        match list {
            ProtectedResourceList::AuthorizationServers => &self.authorization_servers,
            ProtectedResourceList::ScopesSupported => &self.scopes_supported,
            ProtectedResourceList::BearerMethodsSupported => &self.bearer_methods_supported,
        }
    }

    pub fn get(&self, list: ProtectedResourceList) -> Vec<String> {
        self.list(list)
            .read()
            .expect("metadata lock is not poisoned")
            .clone()
    }

    pub fn set(&self, list: ProtectedResourceList, values: Vec<String>) {
        *self
            .list(list)
            .write()
            .expect("metadata lock is not poisoned") = values;
    }

    /// Java's body: `resource`, then each list only when it is not empty.
    pub fn body(&self) -> Value {
        let mut body = Map::new();
        body.insert("resource".into(), json!(self.resource));
        for (key, list) in [
            (
                "authorization_servers",
                ProtectedResourceList::AuthorizationServers,
            ),
            ("scopes_supported", ProtectedResourceList::ScopesSupported),
            (
                "bearer_methods_supported",
                ProtectedResourceList::BearerMethodsSupported,
            ),
        ] {
            let values = self.get(list);
            if !values.is_empty() {
                body.insert(key.into(), json!(values));
            }
        }
        Value::Object(body)
    }
}

/// Mounts `GET /.well-known/oauth-protected-resource`.
pub fn with_protected_resource_metadata(
    router: Router,
    metadata: Arc<ProtectedResourceMetadata>,
) -> Router {
    router.merge(
        Router::new()
            .route("/.well-known/oauth-protected-resource", get(metadata_body))
            .with_state(metadata),
    )
}

async fn metadata_body(State(metadata): State<Arc<ProtectedResourceMetadata>>) -> Json<Value> {
    Json(metadata.body())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn body_lists_the_resource_then_only_non_empty_lists_in_javas_order() {
        let metadata = ProtectedResourceMetadata::new("https://host/platform/mcp");
        assert_eq!(
            metadata.body().to_string(),
            r#"{"resource":"https://host/platform/mcp","bearer_methods_supported":["header"]}"#
        );
        metadata.set(
            ProtectedResourceList::AuthorizationServers,
            vec!["https://as.example.com".into()],
        );
        metadata.set(
            ProtectedResourceList::ScopesSupported,
            vec!["mcp.read".into(), "mcp.write".into()],
        );
        metadata.set(ProtectedResourceList::BearerMethodsSupported, vec![]);
        assert_eq!(
            metadata.body().to_string(),
            r#"{"resource":"https://host/platform/mcp","authorization_servers":["https://as.example.com"],"scopes_supported":["mcp.read","mcp.write"]}"#
        );
    }
}
