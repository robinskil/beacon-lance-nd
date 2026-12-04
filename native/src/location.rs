//! The URI that Lance opens for the `LOCATION` of a table. Beacon owns the rule for `LOCATION`.

use beacon_plugin_sdk::datafusion::catalog::Session;
use beacon_plugin_sdk::datafusion::common::{Result, plan_err};
use beacon_plugin_sdk::host::Host;

/// The URI of `location` for Lance. A session that is not from Beacon keeps `location`.
pub fn lance_uri(state: &dyn Session, location: &str) -> Result<String> {
    match Host::of(state) {
        Ok(host) => resolve(&host, location),
        Err(_) => Ok(location.to_string()),
    }
}

/// The URI of `location` for Lance, with the rule of `host`.
///
/// Lance and Beacon use different `object_store` versions, so Lance opens the URI itself.
fn resolve(host: &Host, location: &str) -> Result<String> {
    let found = host.resolve(location)?;
    let Some(store) = found.store_url else {
        return Ok(found.path);
    };
    let base = host.datasets_base_url();
    let datasets = host.datasets_url();
    let local = base.as_ref().filter(|url| url.scheme() == "file");
    let root = if datasets.as_ref() == Some(&store) {
        match &base {
            Some(base) => base.as_str().to_string(),
            None => return plan_err!("lance_nd: Beacon gives no location for its datasets store"),
        }
    } else if store.as_str() == "file:///" {
        // On a server, `file://` names the local datasets directory.
        match local {
            Some(base) => base.as_str().to_string(),
            None => {
                return plan_err!(
                    "lance_nd: `file://` needs a local datasets store, not `{location}`"
                );
            }
        }
    } else {
        store.as_str().to_string()
    };
    // Both roots end with `/`. Glob characters stay as text, so do not join as a URL.
    Ok(format!("{root}{}", found.path))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use beacon_plugin_sdk::datafusion::common::Result;
    use beacon_plugin_sdk::datafusion::execution::object_store::ObjectStoreUrl;
    use beacon_plugin_sdk::datafusion::prelude::SessionContext;
    use beacon_plugin_sdk::host::{HostApi, ResolvedLocation};
    use beacon_plugin_sdk::object_store::store::ObjectStore;
    use url::Url;

    use super::*;

    /// A host with the rule of Beacon for the cases of these tests.
    #[derive(Debug)]
    struct TestHost {
        base: Option<&'static str>,
    }

    impl HostApi for TestHost {
        fn object_store(&self, _url: &Url) -> Result<Arc<dyn ObjectStore>> {
            plan_err!("no stores in this test")
        }

        fn resolve(&self, location: &str) -> Result<ResolvedLocation> {
            let (store, path) = match location.split_once("://") {
                Some(("datasets", rest)) => (Some("datasets:///".to_string()), rest),
                Some((scheme, rest)) => {
                    let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
                    (Some(format!("{scheme}://{authority}")), path)
                }
                None if self.base.is_none() => (None, location),
                None => (Some("datasets:///".to_string()), location),
            };
            // Beacon keeps a path with no store unchanged.
            let path = match store {
                Some(_) => path.trim_start_matches('/'),
                None => path,
            };
            Ok(ResolvedLocation {
                store_url: store.map(|url| ObjectStoreUrl::parse(url).unwrap()),
                path: path.to_string(),
            })
        }

        fn datasets_url(&self) -> Option<ObjectStoreUrl> {
            self.base
                .map(|_| ObjectStoreUrl::parse("datasets://").unwrap())
        }

        fn datasets_base_url(&self) -> Option<Url> {
            self.base.map(|base| Url::parse(base).unwrap())
        }
    }

    fn uri(base: Option<&'static str>, location: &str) -> Result<String> {
        resolve(&Host::new(Arc::new(TestHost { base })), location)
    }

    #[test]
    fn datasets_paths_go_to_the_datasets_location() {
        let base = Some("file:///beacon/data/datasets/");
        for location in [
            "obs/part_*.lance",
            "/obs/part_*.lance",
            "datasets://obs/part_*.lance",
        ] {
            assert_eq!(
                uri(base, location).unwrap(),
                "file:///beacon/data/datasets/obs/part_*.lance",
                "{location}"
            );
        }
        assert_eq!(
            uri(Some("s3://bucket/"), "obs/a.lance").unwrap(),
            "s3://bucket/obs/a.lance"
        );
    }

    #[test]
    fn file_scheme_names_the_local_datasets_directory() {
        assert_eq!(
            uri(Some("file:///beacon/data/datasets/"), "file:///obs/a.lance").unwrap(),
            "file:///beacon/data/datasets/obs/a.lance"
        );
        let error = uri(Some("s3://bucket/"), "file:///obs/a.lance").unwrap_err();
        assert!(
            error.to_string().contains("local datasets store"),
            "{error}"
        );
    }

    #[test]
    fn other_stores_keep_their_uri() {
        let base = Some("file:///beacon/data/datasets/");
        assert_eq!(
            uri(base, "s3://other/obs/a.lance").unwrap(),
            "s3://other/obs/a.lance"
        );
    }

    #[test]
    fn without_a_datasets_store_the_location_stays() {
        assert_eq!(uri(None, "/data/obs.lance").unwrap(), "/data/obs.lance");
    }

    #[test]
    fn a_session_without_a_host_keeps_the_location() {
        let ctx = SessionContext::new();
        assert_eq!(
            lance_uri(&ctx.state(), "/data/obs.lance").unwrap(),
            "/data/obs.lance"
        );
    }
}
