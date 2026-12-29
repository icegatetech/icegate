//! `CatalogServerConfig::from_file` contract: the file formats the `serve`
//! command accepts, and the validation that must reject a configuration before
//! a listener is bound or S3 is touched.

#![allow(clippy::expect_used)]

use std::path::PathBuf;

use icegate_catalog_s3::{
    CatalogApiConfigError, CatalogPrefix, CatalogServerAzureConfig, CatalogServerConfig, CatalogServerConfigError,
    CatalogServerS3Config, CatalogServerStorageConfig,
};
use tempfile::TempDir;

fn write_config(dir: &TempDir, filename: &str, contents: &str) -> PathBuf {
    let path = dir.path().join(filename);
    std::fs::write(&path, contents).expect("write config fixture");
    path
}

const VALID_YAML: &str = "\
http:
  host: 127.0.0.1
  port: 8181
  prefix: ice/warehouses/my
  default_page_size: 10
  max_page_size: 100
s3:
  bucket: catalog
  region: us-east-1
  endpoint: http://127.0.0.1:9000
  path_style_access: true
  access_key_id: access
  secret_access_key: secret
  warehouse: warehouse
  codec: json
";

const VALID_TOML: &str = "\
[http]
host = \"127.0.0.1\"
port = 8181
prefix = \"ice/warehouses/my\"
default_page_size = 10
max_page_size = 100

[s3]
bucket = \"catalog\"
region = \"us-east-1\"
endpoint = \"http://127.0.0.1:9000\"
path_style_access = true
access_key_id = \"access\"
secret_access_key = \"secret\"
warehouse = \"warehouse\"
codec = \"json\"
";

fn s3_section(config: &CatalogServerConfig) -> &CatalogServerS3Config {
    match &config.storage {
        CatalogServerStorageConfig::S3(s3) => s3,
        CatalogServerStorageConfig::Azure(azure) => panic!("expected an s3 section, got {azure:?}"),
    }
}

fn azure_section(config: &CatalogServerConfig) -> &CatalogServerAzureConfig {
    match &config.storage {
        CatalogServerStorageConfig::Azure(azure) => azure,
        CatalogServerStorageConfig::S3(s3) => panic!("expected an azure section, got {s3:?}"),
    }
}

const AZURE_YAML: &str = "\
http:
  host: 127.0.0.1
  port: 8181
  default_page_size: 10
  max_page_size: 100
azure:
  container: icegate
  endpoint: http://127.0.0.1:10000/devstoreaccount1
  account_name: devstoreaccount1
  account_key: account-key
  warehouse: catalog
";

const AZURE_TOML: &str = "\
[http]
host = \"127.0.0.1\"
port = 8181
default_page_size = 10
max_page_size = 100

[azure]
container = \"icegate\"
endpoint = \"http://127.0.0.1:10000/devstoreaccount1\"
account_name = \"devstoreaccount1\"
account_key = \"account-key\"
warehouse = \"catalog\"
";

/// An `azure` section is the whole storage of a file: no `s3` keys are needed,
/// the codec defaults as it does for `s3`, and both formats agree.
#[test]
fn from_file_loads_an_azure_section_from_yaml_and_toml() {
    let dir = TempDir::new().expect("config fixture directory");
    for (filename, contents) in [("azure.yaml", AZURE_YAML), ("azure.toml", AZURE_TOML)] {
        let path = write_config(&dir, filename, contents);

        let config =
            CatalogServerConfig::from_file(&path).unwrap_or_else(|error| panic!("{filename} must load: {error}"));

        let azure = azure_section(&config);
        assert_eq!(azure.container, "icegate", "{filename}");
        assert_eq!(azure.endpoint, "http://127.0.0.1:10000/devstoreaccount1", "{filename}");
        assert_eq!(azure.account_name, "devstoreaccount1", "{filename}");
        assert_eq!(azure.account_key, "account-key", "{filename}");
        assert_eq!(azure.warehouse, "catalog", "{filename}");
        assert_eq!(azure.codec, "json", "{filename}");
        assert_eq!(
            config.warehouse_uri().expect("warehouse uri"),
            "abfss://icegate@devstoreaccount1.dfs.core.windows.net/catalog",
            "{filename}",
        );
    }
}

/// The server opens one root, so a file must say which: two sections and none
/// are both refused, each with its own error.
#[test]
fn from_file_rejects_a_file_with_both_or_neither_storage_section() {
    let dir = TempDir::new().expect("config fixture directory");
    let azure_block = AZURE_YAML.split_once("azure:\n").expect("azure block").1;
    let both = format!("{VALID_YAML}azure:\n{azure_block}");
    let neither = VALID_YAML.split_once("s3:\n").expect("s3 block").0;

    let both_error = CatalogServerConfig::from_file(write_config(&dir, "both.yaml", &both))
        .map(|_| ())
        .expect_err("both sections must fail");
    let neither_error = CatalogServerConfig::from_file(write_config(&dir, "neither.yaml", neither))
        .map(|_| ())
        .expect_err("no section must fail");

    assert!(
        matches!(both_error, CatalogServerConfigError::ConflictingStorageSections),
        "{both_error}"
    );
    assert!(
        matches!(neither_error, CatalogServerConfigError::MissingStorageSection),
        "{neither_error}"
    );
}

fn assert_full_config(config: &CatalogServerConfig, source: &str) {
    assert_eq!(config.http.host, "127.0.0.1", "{source}");
    assert_eq!(config.http.port, 8181, "{source}");
    assert_eq!(
        config.http.prefix.as_ref().map(CatalogPrefix::as_str),
        Some("ice/warehouses/my"),
        "{source}",
    );
    assert_eq!(config.http.default_page_size, 10, "{source}");
    assert_eq!(config.http.max_page_size, 100, "{source}");
    assert_eq!(s3_section(config).bucket, "catalog", "{source}");
    assert_eq!(s3_section(config).region, "us-east-1", "{source}");
    assert_eq!(
        s3_section(config).endpoint.as_deref(),
        Some("http://127.0.0.1:9000"),
        "{source}"
    );
    assert_eq!(s3_section(config).path_style_access, Some(true), "{source}");
    assert_eq!(s3_section(config).access_key_id.as_deref(), Some("access"), "{source}");
    assert_eq!(
        s3_section(config).secret_access_key.as_deref(),
        Some("secret"),
        "{source}"
    );
    assert_eq!(s3_section(config).warehouse, "warehouse", "{source}");
    assert_eq!(s3_section(config).codec, "json", "{source}");
}

/// One configuration, three accepted spellings: `.yaml`, `.yml`, and `.toml`
/// must load the same settings, or a deployment switching formats would
/// silently change server behavior.
#[test]
fn from_file_loads_the_same_settings_from_yaml_yml_and_toml() {
    let dir = TempDir::new().expect("config fixture directory");
    for (filename, contents) in [
        ("catalog.yaml", VALID_YAML),
        ("catalog.yml", VALID_YAML),
        ("catalog.toml", VALID_TOML),
    ] {
        let path = write_config(&dir, filename, contents);

        let config =
            CatalogServerConfig::from_file(&path).unwrap_or_else(|error| panic!("{filename} must load: {error}"));

        assert_full_config(&config, filename);
    }
}

/// The tri-state matters because an absent value is a decision in itself: the
/// catalog derives addressing from the endpoint only when the operator has not
/// spoken. See `resolve_path_style_access`.
#[test]
fn from_file_preserves_the_path_style_access_tri_state() {
    let dir = TempDir::new().expect("config fixture directory");
    for (value_line, expected) in [
        ("  path_style_access: true\n", Some(true)),
        ("  path_style_access: false\n", Some(false)),
        ("", None),
    ] {
        let contents = format!(
            "\
http:
  host: 127.0.0.1
  port: 8181
  default_page_size: 10
  max_page_size: 100
s3:
  bucket: catalog
  region: us-east-1
{value_line}  warehouse: warehouse
",
        );
        let path = write_config(&dir, "tri-state.yaml", &contents);

        let config = CatalogServerConfig::from_file(&path)
            .unwrap_or_else(|error| panic!("path_style_access {expected:?} must load: {error}"));

        assert_eq!(s3_section(&config).path_style_access, expected);
    }
}

/// `serve` must fail on these before binding a listener or touching S3, and
/// with a config error rather than a late runtime failure.
///
/// The region cases stay quoted strings on purpose: an unquoted blank scalar is
/// YAML `null`, which fails `String` deserialization before the emptiness guard
/// under test ever runs.
#[test]
fn from_file_rejects_unreadable_unsupported_and_invalid_configurations() {
    let dir = TempDir::new().expect("config fixture directory");
    let yaml = |mutate: fn(&str) -> String| mutate(VALID_YAML);

    let cases: Vec<(&str, PathBuf, fn(&CatalogServerConfigError) -> bool)> = vec![
        ("missing file", dir.path().join("absent.yaml"), |error| {
            matches!(error, CatalogServerConfigError::Read { .. })
        }),
        (
            "unsupported extension",
            write_config(&dir, "catalog.json", VALID_YAML),
            |error| matches!(error, CatalogServerConfigError::UnsupportedExtension { .. }),
        ),
        (
            "extensionless path",
            write_config(&dir, "catalog", VALID_YAML),
            |error| matches!(error, CatalogServerConfigError::UnsupportedExtension { .. }),
        ),
        (
            "malformed YAML",
            write_config(&dir, "malformed.yaml", "http: [unterminated"),
            |error| matches!(error, CatalogServerConfigError::Parse(_)),
        ),
        (
            "malformed TOML",
            write_config(&dir, "malformed.toml", "[http\nhost = \"127.0.0.1\""),
            |error| matches!(error, CatalogServerConfigError::Parse(_)),
        ),
        (
            "empty region",
            write_config(
                &dir,
                "empty-region.yaml",
                &yaml(|base| base.replace("region: us-east-1", "region: \"\"")),
            ),
            |error| matches!(error, CatalogServerConfigError::EmptyRegion),
        ),
        (
            "whitespace-only region",
            write_config(
                &dir,
                "whitespace-region.yaml",
                &yaml(|base| base.replace("region: us-east-1", "region: \" \"")),
            ),
            |error| matches!(error, CatalogServerConfigError::EmptyRegion),
        ),
        (
            "access key without secret key",
            write_config(
                &dir,
                "access-only.yaml",
                &yaml(|base| base.replace("  secret_access_key: secret\n", "")),
            ),
            |error| matches!(error, CatalogServerConfigError::AccessKeyWithoutSecretKey),
        ),
        (
            "secret key without access key",
            write_config(
                &dir,
                "secret-only.yaml",
                &yaml(|base| base.replace("  access_key_id: access\n", "")),
            ),
            |error| matches!(error, CatalogServerConfigError::SecretKeyWithoutAccessKey),
        ),
        (
            // Only `http.host` mutates: touching the second `127.0.0.1` (the S3
            // endpoint) could let the case pass on an endpoint guard instead of
            // the listen-host guard under test.
            "unparsable listen host",
            write_config(
                &dir,
                "bad-host.yaml",
                &yaml(|base| base.replace("host: 127.0.0.1", "host: not a host")),
            ),
            |error| matches!(error, CatalogServerConfigError::InvalidListenAddress(_)),
        ),
        (
            "zero default page size",
            write_config(
                &dir,
                "zero-default.yaml",
                &yaml(|base| base.replace("default_page_size: 10", "default_page_size: 0")),
            ),
            |error| {
                matches!(
                    error,
                    CatalogServerConfigError::Api(CatalogApiConfigError::ZeroDefaultPageSize)
                )
            },
        ),
        (
            "zero max page size",
            write_config(
                &dir,
                "zero-max.yaml",
                &yaml(|base| base.replace("max_page_size: 100", "max_page_size: 0")),
            ),
            |error| {
                matches!(
                    error,
                    CatalogServerConfigError::Api(CatalogApiConfigError::ZeroMaxPageSize)
                )
            },
        ),
        (
            "default page size above the maximum",
            write_config(
                &dir,
                "inverted-pages.yaml",
                &yaml(|base| base.replace("max_page_size: 100", "max_page_size: 9")),
            ),
            |error| {
                matches!(
                    error,
                    CatalogServerConfigError::Api(CatalogApiConfigError::DefaultPageSizeExceedsMaximum)
                )
            },
        ),
        (
            "unsupported codec",
            write_config(
                &dir,
                "bad-codec.yaml",
                &yaml(|base| base.replace("codec: json", "codec: bincode")),
            ),
            |error| matches!(error, CatalogServerConfigError::Codec(_)),
        ),
    ];

    for (case, path, error_matches) in cases {
        let error = CatalogServerConfig::from_file(&path)
            .map(|_| ())
            .expect_err(&format!("{case} must fail to load"));

        assert!(error_matches(&error), "{case}: {error}");
    }
}

/// `serve` resolves the listener from the loaded file; host and port must come
/// through as one socket address.
#[test]
fn a_loaded_configuration_resolves_its_listen_address() {
    let dir = TempDir::new().expect("config fixture directory");
    let path = write_config(&dir, "catalog.yaml", VALID_YAML);

    let config = CatalogServerConfig::from_file(&path).expect("valid config");

    assert_eq!(
        config.listen_address().expect("listen address"),
        "127.0.0.1:8181".parse::<std::net::SocketAddr>().expect("socket address"),
    );
}
