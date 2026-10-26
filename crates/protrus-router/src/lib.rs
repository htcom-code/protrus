use arc_swap::ArcSwap;
use protrus_core::{ModuleId, Revision};
use std::{collections::BTreeMap, sync::Arc};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct RouteKey {
    pub method: String,
    pub path: String,
}

impl RouteKey {
    pub fn parse(method: impl Into<String>, path: impl Into<String>) -> Result<Self, RouterError> {
        let method = method.into().to_ascii_uppercase();
        let path = path.into();
        if method.is_empty()
            || !method.bytes().all(|b| b.is_ascii_uppercase() || b == b'-')
            || !path.starts_with('/')
            || path.contains("//")
            || path == "/platform"
            || path.starts_with("/platform/")
        {
            return Err(RouterError::InvalidRoute(format!("{method} {path}")));
        }
        Ok(Self { method, path })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RouteTarget {
    pub module_id: ModuleId,
    pub revision: Revision,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum RouterError {
    #[error("invalid route: {0}")]
    InvalidRoute(String),
    #[error("route {route:?} is already owned by {owner}")]
    Conflict { route: RouteKey, owner: ModuleId },
}

#[derive(Debug)]
pub struct RouteRegistry {
    table: ArcSwap<BTreeMap<RouteKey, RouteTarget>>,
}

impl Default for RouteRegistry {
    fn default() -> Self {
        Self {
            table: ArcSwap::from_pointee(BTreeMap::new()),
        }
    }
}

impl RouteRegistry {
    pub fn resolve(&self, key: &RouteKey) -> Option<RouteTarget> {
        self.table.load().get(key).cloned()
    }
    pub fn snapshot(&self) -> Arc<BTreeMap<RouteKey, RouteTarget>> {
        self.table.load_full()
    }
    pub fn install_or_replace(
        &self,
        module_id: ModuleId,
        revision: Revision,
        routes: impl IntoIterator<Item = RouteKey>,
    ) -> Result<(), RouterError> {
        let routes: Vec<_> = routes.into_iter().collect();
        let current = self.table.load_full();
        let current = current.as_ref();
        for route in &routes {
            if let Some(target) = current.get(route)
                && target.module_id != module_id
            {
                return Err(RouterError::Conflict {
                    route: route.clone(),
                    owner: target.module_id.clone(),
                });
            }
        }
        let mut next = current.clone();
        next.retain(|_, target| target.module_id != module_id);
        for route in routes {
            next.insert(
                route,
                RouteTarget {
                    module_id: module_id.clone(),
                    revision: revision.clone(),
                },
            );
        }
        self.table.store(Arc::new(next));
        Ok(())
    }
    pub fn remove(&self, module_id: &ModuleId) {
        let current = self.table.load_full();
        let mut next = current.as_ref().clone();
        next.retain(|_, target| &target.module_id != module_id);
        self.table.store(Arc::new(next));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;
    #[test]
    fn conflict_does_not_replace_existing_table() {
        let r = RouteRegistry::default();
        let path = RouteKey::parse("get", "/x").unwrap();
        r.install_or_replace(ModuleId::parse("one").unwrap(), Revision(1), [path.clone()])
            .unwrap();
        assert!(matches!(
            r.install_or_replace(ModuleId::parse("two").unwrap(), Revision(1), [path.clone()]),
            Err(RouterError::Conflict { .. })
        ));
        assert_eq!(r.resolve(&path).unwrap().module_id.as_str(), "one");
    }
    #[test]
    fn update_replaces_only_own_routes() {
        let r = RouteRegistry::default();
        let old = RouteKey::parse("GET", "/old").unwrap();
        let new = RouteKey::parse("GET", "/new").unwrap();
        let id = ModuleId::parse("one").unwrap();
        r.install_or_replace(id.clone(), Revision(1), [old.clone()])
            .unwrap();
        r.install_or_replace(id, Revision(2), [new.clone()])
            .unwrap();
        assert!(r.resolve(&old).is_none());
        assert_eq!(r.resolve(&new).unwrap().revision.0, 2);
    }
    #[test]
    fn control_plane_prefix_is_reserved() {
        for path in ["/platform", "/platform/modules"] {
            assert!(matches!(
                RouteKey::parse("GET", path),
                Err(RouterError::InvalidRoute(_))
            ));
        }
        assert!(RouteKey::parse("GET", "/platform-module").is_ok());
    }
    #[test]
    fn concurrent_readers_observe_only_complete_route_snapshots() {
        let registry = Arc::new(RouteRegistry::default());
        let route = RouteKey::parse("GET", "/swap").unwrap();
        let module = ModuleId::parse("swap").unwrap();
        registry
            .install_or_replace(module.clone(), Revision(1), [route.clone()])
            .unwrap();

        let writer_registry = registry.clone();
        let writer_route = route.clone();
        let writer = thread::spawn(move || {
            for revision in 2..=1_001 {
                writer_registry
                    .install_or_replace(module.clone(), Revision(revision), [writer_route.clone()])
                    .unwrap();
            }
        });
        let readers: Vec<_> = (0..4)
            .map(|_| {
                let registry = registry.clone();
                let route = route.clone();
                thread::spawn(move || {
                    for _ in 0..1_000 {
                        assert!(registry.resolve(&route).is_some());
                    }
                })
            })
            .collect();

        writer.join().unwrap();
        for reader in readers {
            reader.join().unwrap();
        }
    }
}
