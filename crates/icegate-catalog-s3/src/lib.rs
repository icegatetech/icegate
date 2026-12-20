//! S3-backed Iceberg catalog with `root.json` CAS synchronization.

mod config;
mod domain;
mod error;
mod infra;
mod services;
mod storage;

#[cfg(feature = "rest")]
pub mod api;
#[cfg(feature = "rest")]
pub mod cli;

#[cfg(test)]
mod tests;

#[cfg(feature = "rest")]
pub use api::{CatalogApiConfig, CatalogApiConfigError, CatalogPrefix, CatalogPrefixError};
#[cfg(feature = "rest")]
pub use config::{
    AZURE_ACCOUNT_KEY_ENV, CatalogServerAzureConfig, CatalogServerConfig, CatalogServerConfigError,
    CatalogServerHttpConfig, CatalogServerS3Config, CatalogServerStorageConfig,
};
pub use config::{
    AzureBlobCatalogConfig, CatalogCodecKind, S3CatalogConfig, UnsupportedCatalogCodecError,
    format_azure_warehouse_uri, format_warehouse_uri, resolve_path_style_access,
};
pub use error::{Error, Result};
pub use infra::retrier::{Retrier, RetrierConfig, RetryError};
pub use services::S3Catalog;
