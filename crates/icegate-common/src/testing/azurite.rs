//! Azure Blob Storage testcontainer (Azurite) for integration tests.
//!
//! Azurite serves the Blob API under a path-style endpoint,
//! `http://<host>:<port>/<account>`, and accepts only the account and key it
//! documents for local development. Both are public constants of the emulator,
//! not secrets.

use std::time::{Duration, Instant};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use hmac::{Hmac, Mac};
use sha2::Sha256;
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
};

use crate::storage::AzureBlobConfig;

/// Container image of the Azure Storage emulator.
const AZURITE_IMAGE: &str = "mcr.microsoft.com/azure-storage/azurite";
/// Pinned Azurite image tag.
const AZURITE_TAG: &str = "3.38.0";
/// Port the Blob service listens on inside the container.
const BLOB_PORT: u16 = 10000;
/// The development account Azurite accepts.
pub const AZURITE_ACCOUNT_NAME: &str = "devstoreaccount1";
/// The key of [`AZURITE_ACCOUNT_NAME`], published with the emulator.
pub const AZURITE_ACCOUNT_KEY: &str =
    "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";
/// Blob service version the container-creation request is signed for.
const BLOB_API_VERSION: &str = "2021-08-06";
/// Bound on the wait for the emulator to accept requests after it starts.
const READY_TIMEOUT: Duration = Duration::from_secs(20);

/// An Azurite container serving the Blob API, removed when dropped.
pub struct AzuriteTestContainer {
    _container: ContainerAsync<GenericImage>,
    endpoint: String,
}

impl AzuriteTestContainer {
    /// Start the emulator's Blob service.
    ///
    /// # Errors
    ///
    /// Returns an error if the container fails to start or its port cannot be
    /// determined.
    pub async fn start() -> Result<Self, Box<dyn std::error::Error>> {
        let image = GenericImage::new(AZURITE_IMAGE, AZURITE_TAG)
            .with_wait_for(WaitFor::message_on_stdout("Azurite Blob service successfully listens"))
            .with_exposed_port(BLOB_PORT.tcp())
            .with_cmd([
                "azurite-blob",
                "--blobHost",
                "0.0.0.0",
                "--blobPort",
                "10000",
                // The client libraries the services use may sign with a newer
                // service version than the pinned emulator knows.
                "--skipApiVersionCheck",
            ]);
        let container = image.start().await?;
        let port = container.get_host_port_ipv4(BLOB_PORT).await?;
        Ok(Self {
            _container: container,
            endpoint: format!("http://127.0.0.1:{port}/{AZURITE_ACCOUNT_NAME}"),
        })
    }

    /// Path-style Blob endpoint of the development account, without a trailing slash.
    #[must_use]
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// The storage backend that addresses this emulator's development account.
    #[must_use]
    pub fn backend_config(&self) -> AzureBlobConfig {
        AzureBlobConfig {
            endpoint: self.endpoint.clone(),
            account_name: AZURITE_ACCOUNT_NAME.to_string(),
            account_key: AZURITE_ACCOUNT_KEY.to_string(),
        }
    }

    /// Create the blob container `container_name`; one that already exists is kept.
    ///
    /// No object-store client the services use creates containers, so the
    /// request is signed here with the account's Shared Key.
    ///
    /// # Errors
    ///
    /// Returns an error if the emulator does not accept the request within the
    /// readiness bound, or answers it with any status but created or conflict.
    pub async fn create_container(&self, container_name: &str) -> Result<(), Box<dyn std::error::Error>> {
        let client = reqwest::Client::new();
        let url = format!("{}/{container_name}?restype=container", self.endpoint);
        let deadline = Instant::now() + READY_TIMEOUT;
        loop {
            let date = chrono::Utc::now().format("%a, %d %b %Y %H:%M:%S GMT").to_string();
            let signature = sign_container_creation(container_name, &date)?;
            let response = client
                .put(&url)
                .header("x-ms-date", &date)
                .header("x-ms-version", BLOB_API_VERSION)
                .header("Content-Length", "0")
                .header("Authorization", format!("SharedKey {AZURITE_ACCOUNT_NAME}:{signature}"))
                .send()
                .await;
            match response {
                Ok(response)
                    if response.status().is_success() || response.status() == reqwest::StatusCode::CONFLICT =>
                {
                    return Ok(());
                }
                Ok(response) => {
                    let status = response.status();
                    let body = response.text().await.unwrap_or_default();
                    return Err(format!("create container {container_name}: {status} {body}").into());
                }
                Err(error) if Instant::now() < deadline => {
                    tracing::debug!(%error, "Azurite not ready yet");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(error) => return Err(error.into()),
            }
        }
    }
}

/// The Shared Key signature of a Create Container request dated `date`.
///
/// The string to sign follows the Blob service's Shared Key scheme: the verb,
/// eleven empty standard headers (the request has no body and no conditions),
/// the `x-ms-*` headers in order, and the canonical resource. A path-style
/// endpoint repeats the account in the canonical resource, once as the account
/// and once as the first path segment.
fn sign_container_creation(container_name: &str, date: &str) -> Result<String, Box<dyn std::error::Error>> {
    let string_to_sign = format!(
        "PUT\n\n\n\n\n\n\n\n\n\n\n\nx-ms-date:{date}\nx-ms-version:{BLOB_API_VERSION}\n\
         /{AZURITE_ACCOUNT_NAME}/{AZURITE_ACCOUNT_NAME}/{container_name}\nrestype:container"
    );
    let key = BASE64.decode(AZURITE_ACCOUNT_KEY)?;
    let mut mac = Hmac::<Sha256>::new_from_slice(&key)?;
    mac.update(string_to_sign.as_bytes());
    Ok(BASE64.encode(mac.finalize().into_bytes()))
}
