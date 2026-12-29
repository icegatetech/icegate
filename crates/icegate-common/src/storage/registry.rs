//! The operator registry: one `OpenDAL` operator per storage identity, kept
//! for the lifetime of the component.
//!
//! An operator carrying the metrics layer is never freed (see the
//! [`layers`](super::layers) module), so both operator paths — the Iceberg
//! storage and the WAL object store — resolve through a registry instead of
//! building their own operator. Everything that decides *which* operator a
//! request gets lives here; the layer stack such an operator carries lives in
//! `layers`.
//!
//! # Limits of the fix
//!
//! The registry removes repeated construction for an identity that has been
//! seen before. It does not remove the `Arc` cycle inside
//! `opendal`'s `observe::MetricsLayer`, so a **stream of identities that never
//! repeat** still grows memory: the REST catalog builds a `FileIO` per table
//! load from the properties the server returns, and a server that vends
//! rotating credentials produces a new identity every time.

use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use dashmap::mapref::one::Ref;
use object_store::ObjectStore;
use object_store_opendal::OpendalStore;
use opendal::Operator;
use opendal::services::S3Config;

use super::base_path::{AZURE_SCHEME, is_local_base_path, split_azure_location, strip_s3_scheme};
use super::builder::{ObjectStoreWithPath, create_local_store, create_memory_store};
use super::config::StorageBackend;
use super::credentials::{StaticCredentials, discard_blank_value};
use super::icegate_s3::{build_azblob_operator, build_s3_operator};
use super::layers::{StorageLayers, StorageLayersConfig};
use crate::error::{CommonError, Result};

/// Region assumed when the storage backend does not name one.
const DEFAULT_S3_REGION: &str = "us-east-1";

/// Number of operators past which a registry is rebuilding rather than reusing.
///
/// The count is per registry and runs from process start, not over a window:
/// nothing is ever evicted, so the number that says whether operators are being
/// reused is the total one registry has ever built.
///
/// A component addresses one bucket with one set of credentials, so the number
/// a deployment reaches is one. A catalog that vends credentials per table load
/// (the REST catalog does) legitimately reaches one operator per table — five,
/// for IceGate's tables — across the warehouse bucket and the catalog bucket,
/// which puts the ceiling of a healthy registry at ten. Past it the registry is
/// building operators it cannot free, and it says so once. A component runs two
/// registries (the Iceberg storage and the object-store path, split in
/// `catalog::builder`), so a process may report the warning twice.
const OPERATOR_WARN_THRESHOLD: usize = 10;

/// An [`S3Config`] together with the digest used to hash it.
///
/// The configuration is part of the operator cache key, and hashing it on
/// every storage operation would mean serializing it again; the digest is
/// therefore computed once, when a storage is built.
#[derive(Clone)]
pub(crate) struct S3ConfigKey {
    config: Arc<S3Config>,
    hash: u64,
}

impl std::fmt::Debug for S3ConfigKey {
    /// Prints the digest only: the configuration holds credentials.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3ConfigKey")
            .field("digest", &self.hash)
            .finish_non_exhaustive()
    }
}

impl S3ConfigKey {
    /// Take ownership of `config` and derive its digest.
    ///
    /// Equal configurations must hash equally, so the digest comes from the
    /// serialized form rather than from a hand-picked subset of fields, which
    /// would silently stop covering a field `OpenDAL` adds later. A
    /// serialization failure only costs collisions — [`PartialEq`] still
    /// decides which entry a lookup finds — so it degrades to a fixed digest
    /// instead of failing the operation.
    pub(crate) fn new(config: S3Config) -> Self {
        let hash = serde_json::to_string(&config).map_or(0, |serialized| {
            let mut hasher = DefaultHasher::new();
            serialized.hash(&mut hasher);
            hasher.finish()
        });
        Self {
            config: Arc::new(config),
            hash,
        }
    }
}

impl PartialEq for S3ConfigKey {
    fn eq(&self, other: &Self) -> bool {
        // The pointer comparison is the fast path for clones of one storage:
        // `new_input`/`new_output` clone the storage per file, and the clones
        // share this `Arc`. Two storages built from separate `FileIO`
        // properties never do, so their lookups compare the fields.
        Arc::ptr_eq(&self.config, &other.config) || self.config == other.config
    }
}

impl Eq for S3ConfigKey {}

impl Hash for S3ConfigKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(self.hash);
    }
}

/// Identity of a cached operator: what it signs with, and what it addresses.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct OperatorKey {
    config: S3ConfigKey,
    bucket: String,
}

/// One built operator and the object store wrapping it.
///
/// The store is built on the first caller that asks for one, so the Iceberg
/// path — which takes the operator itself — pays nothing for it.
struct CachedOperator {
    operator: Operator,
    store: OnceLock<Arc<dyn ObjectStore>>,
}

/// The operators of one component, built once per identity and shared by every
/// caller afterwards.
///
/// An operator is identified by the configuration it signs with plus the bucket
/// it addresses, so two catalogs' credentials never serve each other's tables.
/// Nothing is ever evicted: an operator carrying the metrics layer is retained
/// by `OpenDAL` whether the registry holds it or not (see the `layers`
/// module), so dropping the entry would only make the next request build a
/// second one.
///
/// One registry is one `OpenTelemetry` scope. See the module docs for what the
/// registry does **not** fix.
pub struct OperatorRegistry {
    /// Backend of the object-store paths ([`Self::resolve_object_store`]); the
    /// Iceberg path carries its own configuration in the storage.
    backend: Option<StorageBackend>,
    layers: StorageLayers,
    operators: DashMap<OperatorKey, CachedOperator>,
    /// Drives the one-shot warning; the counter below reports the same number.
    operators_built: AtomicUsize,
    growth_warned: AtomicBool,
}

impl std::fmt::Debug for OperatorRegistry {
    /// Reports the layers and how many operators are cached, never the keys:
    /// a key holds credentials.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OperatorRegistry")
            .field("backend", &self.backend)
            .field("layers", &self.layers)
            .field("operators", &self.operators.len())
            .finish_non_exhaustive()
    }
}

impl OperatorRegistry {
    /// Build a registry whose operators carry the layers `config` describes and
    /// address `backend`.
    ///
    /// Call once per `OpenTelemetry` scope: a second registry means a second
    /// set of instrument registrations, a second cache-sweep task, and — the
    /// reason it matters — a second copy of every operator.
    #[must_use]
    pub fn new(config: &StorageLayersConfig, backend: Option<&StorageBackend>) -> Self {
        Self {
            backend: backend.cloned(),
            layers: StorageLayers::new(config),
            operators: DashMap::new(),
            operators_built: AtomicUsize::new(0),
            growth_warned: AtomicBool::new(false),
        }
    }

    /// Return the object store serving `base_path` together with the path
    /// within that store.
    ///
    /// `s3://` and `s3a://` paths share one operator per bucket, so two paths
    /// under one bucket return the same store and differ only in the returned
    /// prefix. Local and in-memory paths carry no operator and are built per
    /// call.
    ///
    /// # Errors
    ///
    /// Returns [`CommonError::Config`] for an `abfss://` path the backend cannot serve (see
    /// [`Self::split_azure_location`]) or if the AWS credentials are only
    /// partially configured, [`CommonError::Iceberg`] if `OpenDAL` rejects the
    /// S3 configuration (the rejection reaches the caller through
    /// `from_opendal_error`), and [`CommonError::ObjectStore`] if a local store
    /// cannot be opened.
    pub fn resolve_object_store(&self, base_path: &str) -> Result<ObjectStoreWithPath> {
        let (bucket, prefix) = if let Some(container_and_key) = self.split_azure_location(base_path)? {
            container_and_key
        } else if let Some(bucket_and_prefix) = strip_s3_scheme(base_path) {
            bucket_and_prefix
                .split_once('/')
                .map_or_else(|| (bucket_and_prefix, ""), |(bucket, prefix)| (bucket, prefix))
        } else {
            return if is_local_base_path(base_path) {
                create_local_store(base_path)
            } else {
                Ok(create_memory_store(base_path))
            };
        };

        let config = S3ConfigKey::new(self.s3_config()?);
        // Scoped so the cache entry is released before the caller gets the
        // store: holding it blocks every other resolution of the same bucket.
        let store = {
            let cached = self.resolve_cached_operator(&config, bucket)?;
            Arc::clone(
                cached
                    .store
                    .get_or_init(|| Arc::new(OpendalStore::new(cached.operator.clone()))),
            )
        };

        Ok((store, prefix.to_string()))
    }

    /// Return the operator addressing `bucket` with `config`, building it on
    /// first use.
    ///
    /// # Errors
    ///
    /// Returns an error if `OpenDAL` rejects the S3 configuration.
    pub(crate) fn resolve_operator(&self, config: &S3ConfigKey, bucket: &str) -> iceberg::Result<Operator> {
        Ok(self.resolve_cached_operator(config, bucket)?.operator.clone())
    }

    /// Split an `abfss://` `location` into its container and key; `None` for any other
    /// scheme.
    ///
    /// # Errors
    ///
    /// Returns [`CommonError::Config`] for an `abfss://` location when the backend is not
    /// Azure, since its container would otherwise be read as a bucket of another store, and
    /// for one that names no container.
    pub(crate) fn split_azure_location<'a>(&self, location: &'a str) -> Result<Option<(&'a str, &'a str)>> {
        if !location.starts_with(AZURE_SCHEME) {
            return Ok(None);
        }
        if !matches!(self.backend, Some(StorageBackend::Azure(_))) {
            return Err(CommonError::Config(format!(
                "`{location}` is an Azure Blob location, but the storage backend is not azure"
            )));
        }
        split_azure_location(location).map(Some).ok_or_else(|| {
            CommonError::Config(format!(
                "`{location}` names no container: expected abfss://<container>@<host>/<key>"
            ))
        })
    }

    /// Return the cache entry for `(config, bucket)`, building it on first use.
    ///
    /// Building happens while the entry is held, which costs a few microseconds
    /// of contention and buys the guarantee that concurrent misses build one
    /// operator, not one each: every operator ever built is retained.
    fn resolve_cached_operator(
        &self,
        config: &S3ConfigKey,
        bucket: &str,
    ) -> iceberg::Result<Ref<'_, OperatorKey, CachedOperator>> {
        let key = OperatorKey {
            config: config.clone(),
            bucket: bucket.to_string(),
        };
        match self.operators.entry(key) {
            Entry::Occupied(occupied) => Ok(occupied.into_ref().downgrade()),
            Entry::Vacant(vacant) => {
                let built = self.build_operator(&config.config, bucket)?;
                Ok(vacant.insert(built).downgrade())
            }
        }
    }

    /// Build an operator for `bucket` with the full layer stack, and report it.
    ///
    /// With an Azure backend the bucket names the blob container and `config`
    /// is not used: the account key of the backend signs every request.
    fn build_operator(&self, config: &S3Config, bucket: &str) -> iceberg::Result<CachedOperator> {
        let bare_operator = match &self.backend {
            Some(StorageBackend::Azure(azure_config)) => build_azblob_operator(azure_config, bucket)?,
            _ => build_s3_operator(config, bucket)?,
        };
        let operator = self.layers.wrap_operator(bare_operator);

        // Counted here rather than read off the map: the entry that triggered
        // this build is held, and asking the map for its length would wait on
        // that same entry.
        let built = self.operators_built.fetch_add(1, Ordering::Relaxed) + 1;
        // TODO(med): the problem is with Opendal observe::MetricsLayer::layer. In layer() method, Arc<AccessorInfo> is cloned inside HttpClient and AccessorInfo is never released. When creating operators periodically, we get a memory leak.
        if built > OPERATOR_WARN_THRESHOLD && !self.growth_warned.swap(true, Ordering::Relaxed) {
            tracing::warn!(
                operators = built,
                threshold = OPERATOR_WARN_THRESHOLD,
                "built more operators than a stable configuration needs; an operator is retained \
                 for the lifetime of the process, so a configuration that keeps changing (vended \
                 or rotating credentials) grows memory. Reported once"
            );
        }

        Ok(CachedOperator {
            operator,
            store: OnceLock::new(),
        })
    }

    /// The S3 configuration the object-store paths sign with.
    ///
    /// Credentials configured for the backend win; otherwise the ambient AWS
    /// environment is used, which is how a deployment authenticates through an
    /// IAM role. Which sources are tried is decided here; whether the resolved
    /// values are a usable set is [`StaticCredentials::from_parts`]'s rule.
    ///
    /// # Errors
    ///
    /// Returns [`CommonError::Config`] when only one half of the key pair, or a
    /// session token without a key pair, is configured.
    fn s3_config(&self) -> Result<S3Config> {
        // An Azure operator signs with the backend's account key and never
        // reads this config, which then only keys the operator cache; the
        // ambient AWS environment must not be able to fail its resolution.
        if matches!(self.backend, Some(StorageBackend::Azure(_))) {
            return Ok(S3Config::default());
        }
        let (endpoint, region, configured_key_id, configured_secret_key) = match &self.backend {
            Some(StorageBackend::S3(s3)) => (
                s3.endpoint.clone(),
                s3.region.clone(),
                s3.access_key_id.clone(),
                s3.secret_access_key.clone(),
            ),
            _ => (None, DEFAULT_S3_REGION.to_string(), None, None),
        };

        let access_key_id =
            discard_blank_value(configured_key_id).or_else(|| read_environment_value("AWS_ACCESS_KEY_ID"));
        let secret_access_key =
            discard_blank_value(configured_secret_key).or_else(|| read_environment_value("AWS_SECRET_ACCESS_KEY"));
        let session_token = read_environment_value("AWS_SESSION_TOKEN");

        let credentials =
            StaticCredentials::from_parts(access_key_id, secret_access_key, session_token).map_err(|error| {
                CommonError::Config(format!(
                    "S3 credentials from the storage backend or the AWS_* environment: {error}"
                ))
            })?;

        // The bucket is left unset: it is the other half of the cache key, and
        // `build_s3_operator` puts it on the builder.
        let mut config = S3Config::default();
        config.endpoint = endpoint;
        config.region = Some(region);
        if let Some(credentials) = credentials {
            config.access_key_id = Some(credentials.access_key_id);
            config.secret_access_key = Some(credentials.secret_access_key);
            config.session_token = credentials.session_token;
        }
        Ok(config)
    }

    /// How many operators this registry has built, for tests and diagnostics.
    #[cfg(test)]
    pub(crate) fn operator_count(&self) -> usize {
        self.operators.len()
    }

    /// The layers every operator of this registry carries, so tests can prove
    /// they are built once.
    #[cfg(test)]
    pub(crate) const fn layers(&self) -> &StorageLayers {
        &self.layers
    }
}

/// The value of the environment variable `name`, with a blank or unset
/// variable alike read as absent.
fn read_environment_value(name: &str) -> Option<String> {
    discard_blank_value(std::env::var(name).ok())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Barrier;

    use iceberg::io::{S3_ALLOW_ANONYMOUS, S3_DISABLE_CONFIG_LOAD, S3_DISABLE_EC2_METADATA, S3_ENDPOINT, S3_REGION};
    use tracing_subscriber::Registry as TracingRegistry;
    use tracing_subscriber::layer::{Context, Layer, SubscriberExt};

    use super::super::base_path::is_persistent_base_path;
    use super::super::icegate_s3::s3_config_parse;
    use super::*;
    use crate::storage::S3Config as BackendS3Config;

    /// An S3 configuration for a local endpoint with credential and metadata
    /// lookups switched off, so operator construction stays hermetic — no test
    /// here performs any I/O.
    fn hermetic_config(access_key_id: &str) -> S3ConfigKey {
        let props = HashMap::from([
            (S3_ENDPOINT.to_string(), "http://localhost:9000".to_string()),
            (S3_REGION.to_string(), "us-east-1".to_string()),
            (S3_DISABLE_CONFIG_LOAD.to_string(), "true".to_string()),
            (S3_DISABLE_EC2_METADATA.to_string(), "true".to_string()),
            (S3_ALLOW_ANONYMOUS.to_string(), "true".to_string()),
            (iceberg::io::S3_ACCESS_KEY_ID.to_string(), access_key_id.to_string()),
            (iceberg::io::S3_SECRET_ACCESS_KEY.to_string(), "secret".to_string()),
        ]);
        S3ConfigKey::new(s3_config_parse(props).expect("s3 configuration must parse"))
    }

    fn registry() -> OperatorRegistry {
        OperatorRegistry::new(&StorageLayersConfig::default(), None)
    }

    /// The predicate a caller uses to reject a queue or warehouse location that
    /// would silently resolve to process memory, so it has to agree with the
    /// dispatch in [`OperatorRegistry::resolve_object_store`] case for case.
    #[test]
    fn persistent_base_paths_are_exactly_the_ones_backed_by_a_store() {
        for path in [
            "s3://queue/",
            "s3a://queue/segments",
            "file:///var/lib/queue",
            "/var/lib/queue",
        ] {
            assert!(is_persistent_base_path(path), "{path} names a real store");
        }
        // The typo cases are what makes the fallback dangerous: each of these
        // starts a process that accepts writes nothing can read back.
        for path in ["", "s3:/queue/", "queue", "S3://queue/", "memory://queue"] {
            assert!(!is_persistent_base_path(path), "{path} falls back to memory");
        }
    }

    /// Two operators are the same instance when they share one accessor;
    /// a freshly built operator always carries its own.
    fn is_same_operator(left: &Operator, right: &Operator) -> bool {
        Arc::ptr_eq(left.inner(), right.inner())
    }

    /// Counts the WARN events this module emits while it is the default
    /// subscriber, so the growth warning can be asserted where it is observable
    /// — the log is the only place it appears.
    ///
    /// Scoped to the target [`OperatorRegistry`] logs under: an event another
    /// crate emits on the same thread would otherwise be counted as the warning
    /// under test.
    struct WarnCounter(Arc<AtomicUsize>);

    /// The target of the events [`OperatorRegistry::build_operator`] emits —
    /// the module holding this test module, derived rather than spelled out so
    /// renaming the production module cannot silently stop matching. Renaming
    /// this test module still can, and the assertion it would silence is a
    /// zero, which is why that assertion carries a positive control.
    fn registry_target() -> &'static str {
        module_path!().trim_end_matches("::tests")
    }

    impl<S: tracing::Subscriber> Layer<S> for WarnCounter {
        fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
            let metadata = event.metadata();
            if *metadata.level() == tracing::Level::WARN && metadata.target() == registry_target() {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// The regression test for the leak this module exists to avoid: an
    /// operator carrying the metrics layer is never freed, so one identity must
    /// build one operator however many times it is resolved.
    #[test]
    fn a_repeated_identity_builds_one_operator() {
        let registry = registry();
        let config = hermetic_config("key-one");

        let first = registry.resolve_operator(&config, "bucket").expect("first operator");
        for _ in 0..100 {
            let operator = registry.resolve_operator(&config, "bucket").expect("operator");
            assert!(is_same_operator(&first, &operator), "the operator was rebuilt");
        }

        assert_eq!(registry.operator_count(), 1);
    }

    /// A catalog that vends per-table credentials resolves one storage per set
    /// of them: none may be served an operator built from another's, and a set
    /// seen before must not build a second one.
    #[test]
    fn distinct_identities_build_one_operator_each() {
        let registry = registry();
        let first_config = hermetic_config("key-one");
        let second_config = hermetic_config("key-two");

        let first = registry.resolve_operator(&first_config, "bucket").expect("first operator");
        let second = registry.resolve_operator(&second_config, "bucket").expect("second operator");
        let other_bucket = registry
            .resolve_operator(&first_config, "other")
            .expect("other bucket operator");

        assert!(
            !is_same_operator(&first, &second),
            "one bucket addressed with two configurations must not share an operator"
        );
        assert!(
            !is_same_operator(&first, &other_bucket),
            "two buckets must not share an operator"
        );
        assert_eq!(registry.operator_count(), 3);

        // A configuration equal to one already resolved is the same identity,
        // even though the caller built a separate value for it.
        let repeated = registry
            .resolve_operator(&hermetic_config("key-one"), "bucket")
            .expect("repeated operator");
        assert!(is_same_operator(&first, &repeated));
        assert_eq!(registry.operator_count(), 3);
    }

    /// Operators built before a race, so that the count sits one build below
    /// [`OPERATOR_WARN_THRESHOLD`] when it starts.
    ///
    /// Derived from the threshold rather than picked: the warning witnesses a
    /// build only where the next one crosses the threshold, and that has to hold
    /// however the threshold is retuned.
    const OPERATORS_BEFORE_RACE: usize = OPERATOR_WARN_THRESHOLD - 1;

    /// Concurrent misses on one identity must build one operator between them.
    /// The entry is held across the build for exactly this reason, and every
    /// operator ever built is retained, so moving the build outside the entry
    /// would leak one per racing resolver rather than costing a retry.
    ///
    /// The oracle is the number of operators **built**, not the size of the map:
    /// a build moved outside the entry leaves one entry either way, because the
    /// resolvers that lose the insertion race drop the operator they built —
    /// and a dropped operator carrying the metrics layer is exactly what is
    /// never freed. The growth warning is the only place that count is
    /// observable, and it fires past [`OPERATOR_WARN_THRESHOLD`] rather than at
    /// an arbitrary number, so the registry is warmed to one below it first
    /// ([`OPERATORS_BEFORE_RACE`]). The race then builds the operator that
    /// reaches the threshold, and the **second** build within it crosses it and
    /// warns. Racing on an empty registry would leave the oracle blind below
    /// eleven builds, and how many of the resolvers reach the build before the
    /// first insertion is the scheduler's choice, not the registry's.
    ///
    /// That oracle is a negative one, so it carries a positive control: once
    /// the race is over, the same counter under the same subscriber observes a
    /// deliberate rotation past the threshold. Without it the zero would also
    /// hold for a counter that observes nothing at all — a subscriber never
    /// installed, or a target that stopped matching after the test module was
    /// renamed.
    ///
    /// What no oracle here can force is the race itself: the barrier releases
    /// the resolvers together, but nothing makes them overlap, and on a machine
    /// with one free core the first may build and insert while the rest wait for
    /// a slice. The test proves that no extra operator was built when the
    /// resolvers did overlap, and says nothing when they did not.
    ///
    /// Threads, not tasks: `#[tokio::test]` runs a current-thread runtime, on
    /// which the resolutions would serialize and the race never happen. Each
    /// resolver installs the counter itself, because a default subscriber is
    /// per thread and the warning is emitted by whichever thread crosses the
    /// threshold.
    #[test]
    fn concurrent_misses_of_one_identity_build_one_operator() {
        const RESOLVERS: usize = 16;

        let registry = registry();
        let warnings = Arc::new(AtomicUsize::new(0));

        for identity in 0..OPERATORS_BEFORE_RACE {
            registry
                .resolve_operator(&hermetic_config(&format!("warm-up-{identity}")), "bucket")
                .expect("warm-up operator");
        }
        assert_eq!(
            registry.operator_count(),
            OPERATORS_BEFORE_RACE,
            "the race must start one build below the threshold, or its oracle is blind"
        );

        let config = hermetic_config("raced");
        let barrier = Barrier::new(RESOLVERS);

        let operators = std::thread::scope(|scope| {
            let (registry, config, barrier) = (&registry, &config, &barrier);
            // Every resolver is spawned before any is joined: a lazily spawned
            // one would leave the barrier short of its count, and the resolvers
            // already waiting on it would never be released.
            let mut resolvers = Vec::with_capacity(RESOLVERS);
            for _ in 0..RESOLVERS {
                let warnings = Arc::clone(&warnings);
                resolvers.push(scope.spawn(move || {
                    tracing::subscriber::with_default(TracingRegistry::default().with(WarnCounter(warnings)), || {
                        barrier.wait();
                        registry.resolve_operator(config, "bucket").expect("operator")
                    })
                }));
            }
            resolvers
                .into_iter()
                .map(|resolver| resolver.join().expect("resolver thread"))
                .collect::<Vec<_>>()
        });

        assert_eq!(
            warnings.load(Ordering::Relaxed),
            0,
            "a racing miss built an operator of its own instead of sharing one"
        );
        let first = operators.first().expect("every resolver returns an operator");
        for operator in &operators {
            assert!(
                is_same_operator(first, operator),
                "a racing miss built a second operator"
            );
        }
        assert_eq!(registry.operator_count(), OPERATORS_BEFORE_RACE + 1);

        // The positive control. The race left the count at the threshold, so one
        // further identity is what crosses it.
        tracing::subscriber::with_default(
            TracingRegistry::default().with(WarnCounter(Arc::clone(&warnings))),
            || {
                registry
                    .resolve_operator(&hermetic_config("past-the-threshold"), "bucket")
                    .expect("operator past the threshold");
            },
        );
        assert_eq!(
            warnings.load(Ordering::Relaxed),
            1,
            "the counter observes no warning at all, so the zero above proved nothing"
        );
    }

    /// A catalog vending rotating credentials is the case the registry cannot
    /// fix, only report: each rotation is a new identity whose operator is
    /// retained. Two guarantees hold across a rotation — an identity resolved
    /// before it is still served from the cache rather than rebuilt, and the
    /// growth is reported once, past the threshold and not on it.
    #[test]
    fn a_rotation_keeps_earlier_identities_and_warns_once_past_the_threshold() {
        let registry = registry();
        let warnings = Arc::new(AtomicUsize::new(0));
        let oldest = hermetic_config("key-0");

        let first = tracing::subscriber::with_default(
            TracingRegistry::default().with(WarnCounter(Arc::clone(&warnings))),
            || {
                let first = registry.resolve_operator(&oldest, "bucket").expect("oldest operator");
                // One operator exists already, so this reaches the threshold exactly.
                for rotation in 1..OPERATOR_WARN_THRESHOLD {
                    registry
                        .resolve_operator(&hermetic_config(&format!("key-{rotation}")), "bucket")
                        .expect("operator");
                }
                assert_eq!(registry.operator_count(), OPERATOR_WARN_THRESHOLD);
                assert_eq!(
                    warnings.load(Ordering::Relaxed),
                    0,
                    "the threshold itself must not warn"
                );

                for rotation in OPERATOR_WARN_THRESHOLD..OPERATOR_WARN_THRESHOLD + 2 {
                    registry
                        .resolve_operator(&hermetic_config(&format!("key-{rotation}")), "bucket")
                        .expect("operator");
                }
                assert_eq!(
                    warnings.load(Ordering::Relaxed),
                    1,
                    "the growth past the threshold must be reported exactly once"
                );
                first
            },
        );

        let again = registry.resolve_operator(&oldest, "bucket").expect("cached operator");
        assert!(is_same_operator(&first, &again), "the oldest identity was evicted");
        assert_eq!(registry.operator_count(), OPERATOR_WARN_THRESHOLD + 2);
    }

    /// Partially configured credentials must fail before an operator exists:
    /// an access key without its secret signs nothing, and the request-time
    /// failure it would otherwise cause is far from its cause.
    ///
    /// Depends on the ambient environment, which `docs/tests.md` forbids: the
    /// configured backend is only the first source of a secret, and
    /// `s3_config` falls back to `AWS_SECRET_ACCESS_KEY`, which completes the
    /// pair and makes the rejection under test not happen.
    /// Kept because removing it would leave the rule uncovered altogether;
    /// making it hermetic needs the ambient values passed in as an argument,
    /// and `set_var` is unavailable under `unsafe_code = "forbid"`. A failure
    /// here on a machine holding AWS credentials is this, not a regression.
    #[test]
    fn half_a_key_pair_is_rejected() {
        let registry = OperatorRegistry::new(
            &StorageLayersConfig::default(),
            Some(&StorageBackend::S3(BackendS3Config {
                bucket: "bucket".to_string(),
                region: "us-east-1".to_string(),
                endpoint: Some("http://localhost:9000".to_string()),
                access_key_id: Some("key".to_string()),
                secret_access_key: None,
            })),
        );

        let error = registry
            .resolve_object_store("s3://bucket/prefix")
            .expect_err("a half-configured key pair must fail");

        assert!(matches!(error, CommonError::Config(_)), "{error}");
        assert_eq!(registry.operator_count(), 0);
    }

    /// An in-memory path carries no operator: the sweep and the WAL both accept
    /// one in development, and it retains nothing, so it never reaches the
    /// cache. The local path is the other case that carries none, and it is
    /// covered by the `operator_registry_it` integration test — opening a local
    /// store touches the filesystem, which a unit test may not do.
    #[test]
    fn paths_without_an_operator_are_not_cached() {
        let registry = registry();

        let (_, memory_prefix) = registry.resolve_object_store("memory://table").expect("memory store");

        assert_eq!(memory_prefix, "memory://table");
        assert_eq!(registry.operator_count(), 0);
    }

    #[test]
    fn an_azure_location_is_refused_unless_the_backend_is_azure() {
        let registry = OperatorRegistry::new(&StorageLayersConfig::default(), None);

        let result = registry.resolve_object_store("abfss://warehouse@account.dfs.core.windows.net/wal");

        assert!(matches!(result, Err(CommonError::Config(_))));
        assert_eq!(registry.operator_count(), 0);
    }
}
