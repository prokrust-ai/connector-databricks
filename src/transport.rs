use crate::{
    Databricks, changed,
    config::{AuthMode, invalid},
};
use bytes::{Bytes, BytesMut};
use connectrpc::ErrorCode;
use prokrust_connector_sdk::{AttemptContext, Failure, Result, wire::Budget};
use reqwest::{
    Client, RequestBuilder, StatusCode, Url,
    header::{self, HeaderValue},
};
use serde::{Deserialize, de::DeserializeOwned};
use std::{
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};
use tokio::{fs, io::AsyncReadExt};

pub(crate) const MAX_CHUNK: u64 = 64 * 1024 * 1024;
const METADATA: u64 = 4 * 1024 * 1024;
const CREDENTIAL_LIMIT: u64 = 32 * 1024;

// Test the SQL protocol directly against a loopback HTTPS server while
// charging the SDK invocation's counters in production.
pub(crate) trait Meter: Sync {
    fn budget(&self) -> &Budget;
    fn source_request(&self) -> Result<()>;
    fn require_source_capacity(&self, bytes: u64) -> Result<()>;
    fn source_bytes(&self, bytes: u64) -> Result<()>;
}

impl Meter for AttemptContext {
    fn budget(&self) -> &Budget {
        self.budget()
    }
    fn source_request(&self) -> Result<()> {
        self.source_request()
    }
    fn require_source_capacity(&self, n: u64) -> Result<()> {
        self.require_source_capacity(n)
    }
    fn source_bytes(&self, n: u64) -> Result<()> {
        self.source_bytes(n)
    }
}

pub(crate) struct Api {
    pub(crate) workspace: Client,
    pub(crate) storage: Client,
    hosts: Vec<String>,
    pub(crate) secret_root: PathBuf,
    pub(crate) jwt_file: PathBuf,
}

pub(crate) struct Session<'a> {
    pub(crate) source: &'a Databricks,
    pub(crate) context: &'a dyn Meter,
    header: HeaderValue,
}

pub(crate) fn builder() -> reqwest::ClientBuilder {
    Client::builder()
        .https_only(true)
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(30))
        .no_gzip()
        .no_brotli()
        .no_deflate()
        .no_zstd()
}
fn client() -> Result<Client> {
    builder().build().map_err(|_| invalid())
}

impl Api {
    pub(crate) fn new(hosts: Vec<String>) -> Result<Self> {
        Ok(Self {
            workspace: client()?,
            storage: client()?,
            hosts,
            secret_root: "/etc/prokrust/connector/source".into(),
            jwt_file: "/var/run/prokrust/connector/source-identity/token".into(),
        })
    }

    pub(crate) fn storage_url(&self, link: &str) -> Result<Url> {
        let url = Url::parse(link).map_err(|_| rejected())?;
        if link.len() > 32 * 1024
            || url.scheme() != "https"
            || !url.username().is_empty()
            || url.password().is_some()
            || url.port().is_some()
            || url.fragment().is_some()
            || url.query().is_none_or(str::is_empty)
            || !self
                .hosts
                .iter()
                .any(|h| Some(h.as_str()) == url.host_str())
        {
            return Err(rejected());
        }
        Ok(url)
    }
}

impl Databricks {
    pub(crate) fn url(&self, path: &str) -> String {
        format!("https://{}{path}", self.config.workspace_host)
    }
    // One short-lived session per operation. Always reread the current
    // projection so Kubernetes rotations work without a runtime restart.
    pub(crate) async fn session<'a>(&'a self, context: &'a dyn Meter) -> Result<Session<'a>> {
        let api = &self.api;
        let credential = match self.config.auth_mode {
            AuthMode::Federation => read_key(&api.jwt_file).await?,
            mode => {
                // Read exactly the named generation. Never combine two projected Secrets.
                let generation = fs::read_link(api.secret_root.join("..data"))
                    .await
                    .map_err(|_| denied())?;
                if generation.file_name() != Some(generation.as_os_str())
                    || generation.as_os_str().is_empty()
                {
                    return Err(denied());
                }
                let path = api.secret_root.join(&generation);
                let (name, conflict) = if mode == AuthMode::Token {
                    ("token", "client-secret")
                } else {
                    ("client-secret", "token")
                };
                if fs::try_exists(path.join(conflict))
                    .await
                    .map_err(|_| denied())?
                {
                    return Err(denied());
                }
                let value = read_key(&path.join(name)).await?;
                if generation
                    != fs::read_link(api.secret_root.join("..data"))
                        .await
                        .map_err(|_| denied())?
                {
                    return Err(denied());
                }
                value
            }
        };
        let token = match self.config.auth_mode {
            AuthMode::Token => credential,
            mode => {
                let request = api.workspace.post(self.url("/oidc/v1/token"));
                let principal = self.config.principal.as_str();
                let exchange = if mode == AuthMode::Federation {
                    request.form(&[
                        ("client_id", principal),
                        (
                            "grant_type",
                            "urn:ietf:params:oauth:grant-type:token-exchange",
                        ),
                        ("subject_token_type", "urn:ietf:params:oauth:token-type:jwt"),
                        ("subject_token", &credential),
                        ("scope", "sql unity-catalog"),
                    ])
                } else {
                    request
                        .basic_auth(principal, Some(credential))
                        .form(&[("grant_type", "client_credentials"), ("scope", "all-apis")])
                };
                #[derive(Deserialize)]
                struct Token {
                    access_token: String,
                    token_type: String,
                    expires_in: Option<u64>,
                }
                let response: Token =
                    decode(&send(exchange, context, CREDENTIAL_LIMIT * 2, true).await?)?;
                if !response.token_type.eq_ignore_ascii_case("Bearer")
                    || response.expires_in.is_some_and(|s| s < 30)
                {
                    return Err(denied());
                }
                response.access_token
            }
        };
        if token.is_empty()
            || token.len() as u64 > CREDENTIAL_LIMIT
            || !token
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-._~+/=".contains(&b))
        {
            return Err(denied());
        }
        let mut header = HeaderValue::from_str(&format!("Bearer {token}")).map_err(|_| denied())?;
        header.set_sensitive(true);
        let session = Session {
            source: self,
            header,
            context,
        };
        if self.config.auth_mode == AuthMode::Token {
            #[derive(Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct Me {
                user_name: String,
                active: Option<bool>,
            }
            let me: Me = session.get("/api/2.0/preview/scim/v2/Me", &[]).await?;
            if me.active == Some(false) || me.user_name != self.config.principal {
                return Err(denied());
            }
        }
        Ok(session)
    }
}

async fn read_key(path: &Path) -> Result<String> {
    let mut value = String::new();
    fs::File::open(path)
        .await
        .map_err(|_| denied())?
        .take(CREDENTIAL_LIMIT + 1)
        .read_to_string(&mut value)
        .await
        .map_err(|_| denied())?;
    if value.len() as u64 > CREDENTIAL_LIMIT {
        return Err(denied());
    }
    let value = value.trim_end_matches(['\n', '\r']);
    if value.is_empty() || !value.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(denied());
    }
    Ok(value.to_owned())
}

impl Session<'_> {
    pub(crate) async fn get<T: DeserializeOwned>(
        &self,
        path: &str,
        query: &[(&str, &str)],
    ) -> Result<T> {
        let req = self
            .source
            .api
            .workspace
            .get(self.source.url(path))
            .query(query)
            .header(header::AUTHORIZATION, self.header.clone());
        decode(&send(req, self.context, METADATA, true).await?)
    }

    pub(crate) async fn post<T: DeserializeOwned>(
        &self,
        path: &str,
        body: &serde_json::Value,
    ) -> Result<T> {
        let req = self
            .source
            .api
            .workspace
            .post(self.source.url(path))
            .json(body)
            .header(header::AUTHORIZATION, self.header.clone());
        decode(&send(req, self.context, METADATA, false).await?)
    }

    pub(crate) async fn download(&self, link: &str, bytes: u64) -> Result<Bytes> {
        let api = &self.source.api;
        let url = api.storage_url(link)?;
        self.context.require_source_capacity(bytes)?;
        let body = send(
            api.storage.get(url),
            self.context,
            bytes.min(MAX_CHUNK),
            true,
        )
        .await?;
        if body.len() as u64 != bytes {
            return Err(changed());
        }
        Ok(body)
    }
}

fn decode<T: DeserializeOwned>(body: &[u8]) -> Result<T> {
    serde_json::from_slice(body).map_err(|_| rejected())
}

// Retry only idempotent reads and OAuth exchanges, never SQL submissions.
// All requests, including retries and OAuth, consume a common attempt budget.
async fn send(req: RequestBuilder, context: &dyn Meter, limit: u64, replay: bool) -> Result<Bytes> {
    for attempt in 0u64..3 {
        let request = req.try_clone().ok_or_else(rejected)?;
        context.source_request()?;
        let wait = match request
            .header(header::ACCEPT_ENCODING, "identity")
            .send()
            .await
        {
            Ok(mut response) if response.status() == StatusCode::OK => {
                if let Some(n) = response.content_length() {
                    if n > limit {
                        return Err(rejected());
                    }
                    context.require_source_capacity(n)?;
                }
                let mut bytes = BytesMut::new();
                loop {
                    let chunk = response
                        .chunk()
                        .await
                        .map_err(|_| transport_error(replay))?;
                    let Some(chunk) = chunk else {
                        return Ok(bytes.freeze());
                    };
                    context.source_bytes(chunk.len() as u64)?;
                    if (bytes.len() + chunk.len()) as u64 > limit {
                        return Err(rejected());
                    }
                    bytes.extend_from_slice(&chunk);
                }
            }
            Ok(response)
                if response.status().is_server_error()
                    || matches!(
                        response.status(),
                        StatusCode::REQUEST_TIMEOUT | StatusCode::TOO_MANY_REQUESTS
                    ) =>
            {
                let hint = response
                    .headers()
                    .get(header::RETRY_AFTER)
                    .and_then(|h| h.to_str().ok())
                    .and_then(|s| {
                        s.parse::<u64>().ok().map(Duration::from_secs).or_else(|| {
                            Some(
                                httpdate::parse_http_date(s)
                                    .ok()?
                                    .duration_since(SystemTime::now())
                                    .unwrap_or_default(),
                            )
                        })
                    })
                    .unwrap_or_default();
                if !replay {
                    return Err(transport_error(false));
                }
                if attempt == 2 || hint > Duration::from_secs(5) {
                    return Err(transport_error(true)
                        .retryable(hint.as_millis().clamp(1000, u32::MAX as u128) as u32));
                }
                hint
            }
            Ok(response) => {
                return Err(match response.status() {
                    StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => denied(),
                    StatusCode::NOT_FOUND | StatusCode::GONE => changed(),
                    _ => rejected(),
                });
            }
            Err(_) if !replay || attempt == 2 => return Err(transport_error(replay)),
            Err(_) => Duration::ZERO,
        };
        let delay = 200 << attempt;
        tokio::time::sleep(wait.max(Duration::from_millis(
            delay + rand::random_range(0..=delay / 2),
        )))
        .await;
    }
    unreachable!()
}

fn transport_error(replay: bool) -> Failure {
    if replay {
        Failure::unavailable(
            "SOURCE_UNAVAILABLE",
            "Databricks or its result storage is temporarily unavailable",
        )
    } else {
        Failure::new(
            ErrorCode::FailedPrecondition,
            "STATEMENT_OUTCOME_UNKNOWN",
            "Databricks request outcome unknown, check warehouse activity before replanning",
        )
    }
}
pub(crate) fn denied() -> Failure {
    Failure::new(
        ErrorCode::PermissionDenied,
        "SOURCE_ACCESS_DENIED",
        "Databricks identity or source access rejected",
    )
}
pub(crate) fn rejected() -> Failure {
    Failure::new(
        ErrorCode::FailedPrecondition,
        "SOURCE_REQUEST_REJECTED",
        "Unexpected Databricks response or disabled external results",
    )
}
