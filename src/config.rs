use crate::{CONNECTION_SCHEMA, Databricks, transport::Api};
use prokrust_connector_sdk::{Failure, Result, RuntimeSettings, SelectorSchemas, make_selector};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, PartialEq, Eq, Clone)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Config {
    pub(crate) workspace_host: String,
    pub(crate) warehouse_id: String,
    pub(crate) catalog: String,
    pub(crate) schemas: Vec<String>,
    pub(crate) principal: String,
    pub(crate) auth_mode: AuthMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    credentials_secret_ref: Option<Secret>,
}

#[derive(Serialize, Deserialize, PartialEq, Eq, Clone, Copy)]
#[serde(rename_all = "camelCase")]
pub(crate) enum AuthMode {
    Federation,
    Token,
    #[serde(rename = "oauthM2M")]
    OAuthM2M,
}

#[derive(Serialize, Deserialize, PartialEq, Eq, Clone)]
#[serde(deny_unknown_fields)]
struct Secret {
    name: String,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Provider {
    bindings: Vec<Binding>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Binding {
    namespace: String,
    connection: Config,
    storage_hosts: Vec<String>,
}

pub(crate) fn invalid() -> Failure {
    Failure::invalid(
        "SOURCE_CONFIG_INVALID",
        "Databricks requires one exact installer binding, approved credentials and approved storage hosts",
    )
}

impl Databricks {
    pub async fn from_runtime(cfg: Config, provider: Provider) -> Result<Self> {
        let settings: RuntimeSettings = serde_json::from_str(
            &std::env::var("PROKRUST_CONNECTOR_RUNTIME_JSON").map_err(|_| invalid())?,
        )
        .map_err(|_| invalid())?;
        let namespace = &settings.identity.connection.namespace;
        let key: [u8; 32] = tokio::fs::read("/etc/prokrust/connector/pages/key")
            .await
            .map_err(|_| invalid())?
            .try_into()
            .map_err(|_| invalid())?;
        Self::new(cfg, provider, namespace, key)
    }

    pub fn new(
        mut config: Config,
        provider: Provider,
        namespace: &str,
        key: [u8; 32],
    ) -> Result<Self> {
        let schemas = SelectorSchemas::new([("config-v1", CONNECTION_SCHEMA)])?;
        let value = serde_json::to_value(&config).map_err(|_| invalid())?;
        if schemas
            .validate(&make_selector("config-v1", &value)?)
            .is_err()
            || config.credentials_secret_ref.as_ref().is_some_and(|s| {
                s.name.starts_with("connector-")
                    || s.name.starts_with("prokrust-connector-runtime-artifact-")
            })
            || namespace.is_empty()
        {
            return Err(invalid());
        }
        config.schemas.sort();
        let mut options = provider.bindings.into_iter().filter_map(|mut b| {
            b.connection.schemas.sort();
            (b.namespace == namespace && b.connection == config).then_some(b.storage_hosts)
        });
        let hosts = options.next().ok_or_else(invalid)?;
        if options.next().is_some()
            || !(1..=16).contains(&hosts.len())
            || !hosts.iter().all(|host| storage_host(host))
        {
            return Err(invalid());
        }
        // Derive a purpose-specific key shared by replicas of this connection. A
        // supplied source view must not turn into an arbitrary statement reader.
        let root = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, &key);
        let derived = ring::hmac::sign(&root, b"prokrust/databricks/sql-snapshot/v1");
        Ok(Self {
            api: Api::new(hosts)?,
            config,
            snapshot_key: ring::hmac::Key::new(ring::hmac::HMAC_SHA256, derived.as_ref()),
        })
    }
}

fn storage_host(host: &str) -> bool {
    host.len() <= 253
        && host.split('.').all(|part| {
            !part.is_empty()
                && part.len() <= 63
                && !part.starts_with('-')
                && !part.ends_with('-')
                && part
                    .bytes()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
        })
        && (host == "storage.googleapis.com"
            || host.ends_with(".storage.googleapis.com")
            || host
                .strip_suffix(".storage.cloud.databricks.com")
                .is_some_and(|region| {
                    !region.contains('.')
                        && region
                            .rsplit_once('-')
                            .is_some_and(|(_, number)| number.bytes().all(|b| b.is_ascii_digit()))
                })
            || host.ends_with(".blob.core.windows.net")
            || host.ends_with(".dfs.core.windows.net")
            || (host.ends_with(".amazonaws.com")
                && host.split('.').any(|s| s == "s3" || s.starts_with("s3-"))))
}
