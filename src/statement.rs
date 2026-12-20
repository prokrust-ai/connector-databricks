//! Execute one read-only projection. Only the statement handle and validated
//! result layout survive planning. Never retain any external URL or header.
use bytes::Bytes;
use prokrust_connector_sdk::{Failure, Result, now};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::time::Duration;

use crate::{
    catalog::Column,
    changed,
    transport::{MAX_CHUNK, Session, denied, rejected},
};

const STATEMENTS: &str = "/api/2.0/sql/statements";
const MAX_CHUNKS: usize = 512;
const MAX_ROWS_PER_CHUNK: u64 = 10_000_000;
const BYTE_LIMIT: u64 = 8 * 1024 * 1024 * 1024;

#[derive(Deserialize)]
struct Statement {
    statement_id: String,
    status: Status,
    manifest: Option<Manifest>,
    result: Option<Inline>,
}
#[derive(Deserialize)]
struct Status {
    state: String,
}
#[derive(Deserialize)]
struct Inline {
    data_array: Option<Vec<Vec<String>>>,
}

#[derive(Deserialize)]
pub(crate) struct Manifest {
    format: String,
    schema: ResultSchema,
    total_chunk_count: usize,
    total_row_count: u64,
    total_byte_count: Option<u64>,
    truncated: bool,
    #[serde(default)]
    chunks: Vec<Chunk>,
}

#[derive(Deserialize)]
struct ResultSchema {
    column_count: usize,
    columns: Vec<Column>,
}

#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct Chunk {
    pub chunk_index: usize,
    pub row_offset: u64,
    pub row_count: u64,
    #[serde(default)]
    pub byte_count: u64,
}

#[derive(Deserialize)]
struct Links {
    external_links: Vec<Link>,
}
#[derive(Deserialize)]
struct Link {
    #[serde(flatten)]
    meta: Chunk,
    external_link: String,
}

impl Manifest {
    pub(crate) fn layout(self, columns: &[Column]) -> Result<Vec<Chunk>> {
        if self.truncated {
            return Err(Failure::invalid(
                "SOURCE_RESULT_TRUNCATED",
                "The warehouse truncated its result. Narrow the table or projected columns.",
            ));
        }
        if self.format != "ARROW_STREAM"
            || self.schema.column_count != columns.len()
            || self.schema.columns.len() != columns.len()
            || self.chunks.len() != self.total_chunk_count
            || self.chunks.len() > MAX_CHUNKS
        {
            return Err(changed());
        }
        for (position, (actual, expected)) in self.schema.columns.iter().zip(columns).enumerate() {
            if actual.position != position
                || actual.name != expected.name
                || actual.logical_type()? != expected.logical_type()?
            {
                return Err(changed());
            }
        }
        let (mut rows, mut bytes) = (0, 0);
        for (i, c) in self.chunks.iter().enumerate() {
            if c.chunk_index != i
                || c.row_offset != rows
                || c.row_count > MAX_ROWS_PER_CHUNK
                || c.byte_count > MAX_CHUNK
                || (c.row_count == 0 && self.total_row_count > 0)
                || (c.byte_count == 0 && c.row_count > 0)
            {
                return Err(changed());
            }
            rows += c.row_count;
            bytes += c.byte_count;
        }
        if rows != self.total_row_count
            || self.total_byte_count.is_some_and(|n| n != bytes)
            || bytes > BYTE_LIMIT
        {
            return Err(changed());
        }
        Ok(self.chunks)
    }
}

pub(crate) fn valid_statement_id(id: &str) -> bool {
    id.len() == 36
        && id.bytes().enumerate().all(|(i, b)| {
            if matches!(i, 8 | 13 | 18 | 23) {
                b == b'-'
            } else {
                b.is_ascii_hexdigit()
            }
        })
}

impl Session<'_> {
    pub(crate) async fn probe_warehouse(&self) -> Result<()> {
        let response = self
            .execute(
                json!({
                    "statement":"SELECT session_user()",
                    "warehouse_id":self.source.config.warehouse_id,
                    "format":"JSON_ARRAY","disposition":"INLINE",
                    "wait_timeout":"10s","on_wait_timeout":"CANCEL"
                }),
                Duration::from_secs(15),
            )
            .await?;
        let rows = response
            .result
            .and_then(|r| r.data_array)
            .ok_or_else(rejected)?;
        if rows != [vec![self.source.config.principal.clone()]] {
            return Err(denied());
        }
        Ok(())
    }

    pub(crate) async fn query(
        &self,
        schema: &str,
        table: &str,
        columns: &[Column],
        row_limit: Option<u64>,
    ) -> Result<(String, Vec<Chunk>)> {
        let projection = columns
            .iter()
            .map(|col| format!("`{}`", col.name))
            .collect::<Vec<_>>()
            .join(", ");
        let config = &self.source.config;
        let mut body = json!({
            "statement":format!("SELECT {projection} FROM `{}`.`{schema}`.`{table}`",config.catalog),
            "warehouse_id":config.warehouse_id,"format":"ARROW_STREAM","disposition":"EXTERNAL_LINKS",
            "wait_timeout":"0s","on_wait_timeout":"CONTINUE","byte_limit":BYTE_LIMIT,
        });
        if let Some(n) = row_limit {
            body["row_limit"] = json!(n.clamp(1, i64::MAX as u64));
        }
        let response = self.execute(body, Duration::from_secs(180)).await?;
        let chunks = response.manifest.ok_or_else(rejected)?.layout(columns)?;
        if row_limit.is_some_and(|n| chunks.iter().map(|c| c.row_count).sum::<u64>() > n) {
            return Err(Failure::invalid(
                "BUDGET_EXCEEDED",
                "Result exceeds the authorized row count",
            ));
        }
        Ok((response.statement_id, chunks))
    }

    async fn execute(&self, body: Value, cap: Duration) -> Result<Statement> {
        let deadline = self
            .context
            .budget()
            .deadline
            .as_option()
            .ok_or_else(rejected)?;
        let remaining =
            Duration::from_secs((deadline.seconds - now().seconds).max(0) as u64).min(cap);
        if remaining < Duration::from_secs(4) {
            return Err(rejected());
        }
        let mut id = None;
        // Reserve time for a best-effort cancellation, subject to the request budget.
        let execute = async {
            let mut response: Statement = self.post(STATEMENTS, &body).await?;
            if !valid_statement_id(&response.statement_id) {
                return Err(rejected());
            }
            let handle = response.statement_id.clone();
            id = Some(handle.clone());
            let mut delay = Duration::from_millis(250);
            loop {
                if response.statement_id != handle {
                    return Err(changed());
                }
                match response.status.state.as_str() {
                    "SUCCEEDED" => return Ok(response),
                    "PENDING" | "RUNNING" => (),
                    "FAILED" | "CANCELED" | "CLOSED" => {
                        id = None;
                        return Err(rejected());
                    }
                    _ => return Err(rejected()),
                }
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(3));
                response = self.get(&format!("{STATEMENTS}/{handle}"), &[]).await?;
            }
        };
        let outcome = tokio::time::timeout(remaining - Duration::from_secs(3), execute)
            .await
            .unwrap_or_else(|_| {
                Err(Failure::invalid(
                    "STATEMENT_TIMEOUT",
                    "SQL statement did not complete within the execution window",
                ))
            });
        if outcome.is_err()
            && let Some(id) = id
        {
            let path = format!("{STATEMENTS}/{id}/cancel");
            let body = json!({});
            let cancel = self.post::<Value>(&path, &body);
            let _ = tokio::time::timeout(Duration::from_secs(2), cancel).await;
        }
        outcome
    }

    pub(crate) async fn read_chunk(&self, id: &str, chunk: &Chunk) -> Result<Bytes> {
        let path = format!("{STATEMENTS}/{id}/result/chunks/{}", chunk.chunk_index);
        for attempt in 0..2 {
            let mut links: Links = self.get(&path, &[]).await?;
            let link = links.external_links.pop().ok_or_else(changed)?;
            if !links.external_links.is_empty() || link.meta != *chunk {
                return Err(changed());
            }
            match self.download(&link.external_link, chunk.byte_count).await {
                Err(f) if attempt == 0 && f.reason() == "SOURCE_ACCESS_DENIED" => continue,
                result => return result,
            }
        }
        unreachable!()
    }
}
