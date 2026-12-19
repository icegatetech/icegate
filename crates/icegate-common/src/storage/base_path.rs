//! Base-path parsing: which store a configured location names.
//!
//! A base path is what an operator configures a component with (`queue.common.base_path`,
//! a warehouse location). This module answers what such a string names — S3, the local
//! filesystem, or nothing recognisable — and nothing else; picking and caching the
//! operator that serves it is the [`registry`](super::registry)'s job. The two are kept
//! apart because the predicate below is a config-validation tool, used by callers that
//! never resolve a store at all.

/// URI schemes served from S3.
const S3_SCHEMES: [&str; 2] = ["s3://", "s3a://"];

/// URI scheme served from the local filesystem; a leading `/` names one too.
const LOCAL_SCHEME: &str = "file://";

/// `base_path` without its `s3://` or `s3a://` scheme, leaving `bucket/prefix`; `None` for any
/// other path.
///
/// These are the schemes a base path such as `queue.common.base_path` resolves to S3, so a
/// component accepting an S3 location of its own recognises exactly the same ones.
#[must_use]
pub fn strip_s3_scheme(base_path: &str) -> Option<&str> {
    S3_SCHEMES.iter().find_map(|scheme| base_path.strip_prefix(scheme))
}

/// URI scheme of Azure Data Lake Storage Gen2 locations.
pub(super) const AZURE_SCHEME: &str = "abfss://";

/// Split an `abfss://<container>@<account host>/<key>` location into its
/// container and key.
///
/// The host is dropped on purpose: the configured storage backend, not the
/// location, chooses the account endpoint, so one location resolves against
/// Azure and against an emulator alike.
pub(super) fn split_azure_location(location: &str) -> Option<(&str, &str)> {
    let without_scheme = location.strip_prefix(AZURE_SCHEME)?;
    let (authority, key) = without_scheme.split_once('/').unwrap_or((without_scheme, ""));
    let (container, _host) = authority.split_once('@')?;
    (!container.is_empty()).then_some((container, key))
}

/// Whether `base_path` names a local filesystem location.
pub(super) fn is_local_base_path(base_path: &str) -> bool {
    base_path.starts_with(LOCAL_SCHEME) || base_path.starts_with('/')
}

/// Whether [`OperatorRegistry::resolve_object_store`](super::OperatorRegistry::resolve_object_store)
/// maps `base_path` onto a store that outlives the process.
///
/// Everything it does not recognise — an empty string, a typo such as `s3:/`,
/// a bare bucket name — resolves to a fresh in-memory store instead of an
/// error, because tests and the in-memory catalog depend on that fallback.
/// A component whose data MUST land in object storage therefore has to reject
/// such a path itself, before it resolves one: writes to the fallback are
/// accepted, reads return nothing, and the process is the only place the data
/// ever was.
#[must_use]
pub fn is_persistent_base_path(base_path: &str) -> bool {
    strip_s3_scheme(base_path).is_some() || split_azure_location(base_path).is_some() || is_local_base_path(base_path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_azure_location_splits_into_container_and_key() {
        assert_eq!(
            split_azure_location("abfss://warehouse@account.dfs.core.windows.net/catalog/tables/t"),
            Some(("warehouse", "catalog/tables/t"))
        );
    }

    #[test]
    fn an_azure_container_root_has_an_empty_key() {
        assert_eq!(
            split_azure_location("abfss://warehouse@account.dfs.core.windows.net"),
            Some(("warehouse", ""))
        );
    }

    #[test]
    fn locations_without_a_container_are_not_azure_locations() {
        assert_eq!(split_azure_location("abfss://account.dfs.core.windows.net/key"), None);
        assert_eq!(split_azure_location("abfss://@account.dfs.core.windows.net/key"), None);
        assert_eq!(split_azure_location("s3://warehouse/key"), None);
    }

    #[test]
    fn an_azure_location_is_persistent() {
        assert!(is_persistent_base_path("abfss://queue@account.dfs.core.windows.net/"));
    }
}
