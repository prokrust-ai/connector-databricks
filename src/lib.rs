//! Read-only Databricks SQL provider for Unity Catalog managed Delta tables.
mod arrow_data;
mod catalog;
mod config;
mod statement;
mod transport;

use async_trait::async_trait;
use buffa_types::google::protobuf::Timestamp;
use bytes::Bytes;
use connectrpc::ErrorCode;
use prokrust_connector_sdk::{
    AttemptContext, Failure, OutputWriter, PartitionWriter, PartitionedSource, PlanDefinition,
    Result, SelectorSchemas, now, protocol::sha256_hex, wire::*,
};
use ring::hmac;
use serde::{Deserialize, Serialize};

use catalog::{Column, schema_for};
pub use config::{Config, Provider};
use statement::Chunk;
use transport::Api;

pub const CAPABILITIES: &[&str] = &[
    "probe",
    "browse",
    "inspect",
    "logical-rows",
    "atomic-source-snapshot",
    "source-byte-budget",
    "source-row-budget",
    "staged-byte-budget",
    "source-request-budget",
];
pub const SELECTOR_SCHEMA: &str = include_str!("../descriptor/selector-v1.json");
pub const CONNECTION_SCHEMA: &str = include_str!("../descriptor/connection-v1.json");
const WINDOW_SECONDS: i64 = 600;
const MAX_FILE_ROWS: usize = 8192;

pub struct Databricks {
    config: Config,
    api: Api,
    snapshot_key: hmac::Key,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    version: u8,
    schema: String,
    table: String,
    table_id: String,
    projection: Vec<String>,
    columns: Vec<Column>,
    statement_id: String,
    chunks: Vec<Chunk>,
    resolved: i64,
}

impl Databricks {
    pub fn schemas() -> Result<SelectorSchemas> {
        SelectorSchemas::new([("v1", SELECTOR_SCHEMA)])
    }

    fn locator(&self, s: &Snapshot) -> String {
        format!(
            "databricks://{}/{}/{}/{}",
            self.config.workspace_host, self.config.catalog, s.schema, s.table
        )
    }

    fn identity(&self, s: &Snapshot) -> Result<String> {
        Ok(format!(
            "{}#source={}",
            self.locator(s),
            sha256_hex(&canonical(&(&self.config, &s.table_id))?)
        ))
    }

    fn pin(&self, s: &Snapshot) -> Result<SourceView> {
        let identity = self.identity(s)?;
        let mut bytes = canonical(s)?;
        let mut mac = hmac::Context::with_key(&self.snapshot_key);
        mac.update(identity.as_bytes());
        mac.update(&[0]);
        mac.update(&bytes);
        bytes.extend_from_slice(mac.sign().as_ref());
        if bytes.len() > 64 * 1024 {
            return Err(Failure::invalid(
                "SOURCE_SNAPSHOT_LIMIT",
                "Databricks schema and chunk layout exceed the snapshot limit",
            ));
        }
        Ok(SourceView {
            consistency: Consistency::AtomicSourceSnapshot.into(),
            source_identity: identity,
            snapshot_descriptor: bytes,
            resolved_at: timestamp(s.resolved).into(),
            expires_at: timestamp(s.resolved + WINDOW_SECONDS).into(),
            ..Default::default()
        })
    }

    fn open(&self, view: &SourceView) -> Result<Snapshot> {
        let bytes = &view.snapshot_descriptor;
        if !(33..=64 * 1024).contains(&bytes.len()) {
            return Err(changed());
        }
        let (json, tag) = bytes.split_at(bytes.len() - 32);
        let mut authenticated = view.source_identity.as_bytes().to_vec();
        authenticated.push(0);
        authenticated.extend_from_slice(json);
        hmac::verify(&self.snapshot_key, &authenticated, tag).map_err(|_| changed())?;
        let s: Snapshot = serde_json::from_slice(json).map_err(|_| changed())?;
        if s.version != 1
            || !self.config.schemas.contains(&s.schema)
            || !statement::valid_statement_id(&s.statement_id)
            || view.source_identity != self.identity(&s)?
            || view.consistency.as_known() != Some(Consistency::AtomicSourceSnapshot)
            || view.resolved_at.as_option() != Some(&timestamp(s.resolved))
            || view.expires_at.as_option() != Some(&timestamp(s.resolved + WINDOW_SECONDS))
            || now().seconds >= s.resolved + WINDOW_SECONDS
        {
            return Err(changed());
        }
        Ok(s)
    }

    async fn freeze(
        &self,
        schema: String,
        table: String,
        input: &ExecutionInput,
        ctx: &dyn transport::Meter,
    ) -> Result<(Snapshot, SourceView)> {
        let session = self.session(ctx).await?;
        let metadata = session.table(&schema, &table).await?;
        let projection = input.planning_options.projected_source_fields.clone();
        let columns = metadata.project(&projection)?;
        schema_for(&columns)?;
        let (statement_id, chunks) = session
            .query(
                &schema,
                &table,
                &columns,
                input.total_budget.max_source_rows,
            )
            .await?;
        let resolved = now().seconds;
        // Detect concurrent table replacement even if the new schema is identical.
        let post = session.table(&schema, &table).await?;
        if post.table_id != metadata.table_id || post.project(&projection)? != columns {
            return Err(changed());
        }
        let snapshot = Snapshot {
            version: 1,
            schema,
            table,
            table_id: metadata.table_id,
            projection,
            columns,
            statement_id,
            chunks,
            resolved,
        };
        let view = self.pin(&snapshot)?;
        Ok((snapshot, view))
    }

    fn authorized_chunk<'a>(
        &self,
        view: &SourceView,
        part: &Partition,
        s: &'a Snapshot,
    ) -> Result<&'a Chunk> {
        let chunk = s.chunks.get(part.ordinal as usize).ok_or_else(changed)?;
        if part.read_descriptor != partition_descriptor(view, chunk)? {
            return Err(changed());
        }
        Ok(chunk)
    }
}

fn partition_descriptor(view: &SourceView, chunk: &Chunk) -> Result<Vec<u8>> {
    canonical(&(sha256_hex(&view.snapshot_descriptor), chunk))
}

#[async_trait]
impl PartitionedSource for Databricks {
    async fn plan(
        &self,
        input: &ExecutionInput,
        partitions: &mut PartitionWriter,
        context: &AttemptContext,
    ) -> Result<PlanDefinition> {
        context.source_rows(0)?;
        if !input
            .planning_options
            .accepted_consistency
            .contains(&Consistency::AtomicSourceSnapshot.into())
        {
            return Err(Failure::invalid(
                "SOURCE_VIEW_UNSUPPORTED",
                "Databricks requires an atomic statement snapshot",
            ));
        }
        let (schema, table) = self.table_selector(&input.selector)?;
        let (s, source_view) =
            if let Some(view) = input.planning_options.required_source_view.as_option() {
                let s = self.open(view)?;
                if s.schema != schema
                    || s.table != table
                    || s.projection != input.planning_options.projected_source_fields
                {
                    return Err(changed());
                }
                (s, view.clone())
            } else {
                self.freeze(schema, table, input, context).await?
            };
        for chunk in &s.chunks {
            partitions
                .append(
                    partition_descriptor(&source_view, chunk)?,
                    Some(chunk.byte_count + 128 * 1024),
                    Some(chunk.row_count),
                )
                .await?;
        }
        Ok(PlanDefinition {
            source_view,
            output_kind: OutputKind::LogicalRows,
            schema: Some(schema_for(&s.columns)?),
            max_parallelism: (s.chunks.len() as u32)
                .clamp(1, 8)
                .min(input.planning_options.desired_parallelism.unwrap_or(8)),
            projected_source_fields: s.projection,
            release_descriptor: Bytes::new(),
        })
    }

    async fn stage(
        &self,
        plan: &ScanPlan,
        part: &Partition,
        output: &mut OutputWriter,
        context: &AttemptContext,
    ) -> Result<()> {
        let view = &plan.source_view;
        let s = self.open(view)?;
        let chunk = self.authorized_chunk(view, part, &s)?;
        if plan.schema.as_option() != Some(&schema_for(&s.columns)?)
            || plan.projected_source_fields != s.projection
            || plan.partition_count != s.chunks.len() as u64
        {
            return Err(changed());
        }
        context.source_rows(0)?;
        if chunk.row_count == 0 {
            return Ok(());
        }
        if context
            .budget()
            .max_source_rows
            .is_some_and(|rows| rows < chunk.row_count)
        {
            return Err(Failure::invalid(
                "BUDGET_EXCEEDED",
                "Partition exceeds authorized row count",
            ));
        }
        let session = self.session(context).await?;
        let data = session.read_chunk(&s.statement_id, chunk).await?;
        let source = SourceObject {
            source_id: sha256_hex(&canonical(&(&view.source_identity, &s.statement_id))?),
            original_locator: self.locator(&s),
            version: sha256_hex(&view.snapshot_descriptor),
            ..Default::default()
        };
        let mut offset = chunk.row_offset;
        let end = offset + chunk.row_count;
        for batch in arrow_data::reader(data)? {
            context.check()?;
            let batch = batch.map_err(|_| changed())?;
            if batch.num_rows() as u64 > end - offset {
                return Err(changed());
            }
            context.source_rows(batch.num_rows() as u64)?;
            let batch = arrow_data::normalize(batch, &s.columns)?;
            for start in (0..batch.num_rows()).step_by(MAX_FILE_ROWS) {
                context.check()?;
                let n = MAX_FILE_ROWS.min(batch.num_rows() - start);
                let (data, lineage) =
                    arrow_data::logical_pair(&batch.slice(start, n), &source.source_id, offset)?;
                output
                    .logical(
                        data,
                        lineage,
                        SourceInventory {
                            sources: vec![source.clone()],
                            ..Default::default()
                        },
                        n as u64,
                    )
                    .await?;
                offset += n as u64;
            }
        }
        if offset != end {
            return Err(changed());
        }
        Ok(())
    }

    async fn release(&self, _input: &ExecutionInput, _plan: Option<&ScanPlan>) -> Result<()> {
        // Completed statement results expire under the workspace retention policy.
        Ok(())
    }
}

fn timestamp(seconds: i64) -> Timestamp {
    Timestamp {
        seconds,
        ..Default::default()
    }
}
fn canonical(input: &impl Serialize) -> Result<Vec<u8>> {
    serde_json_canonicalizer::to_vec(input).map_err(|_| changed())
}
fn changed() -> Failure {
    Failure::new(
        ErrorCode::FailedPrecondition,
        "SOURCE_CHANGED",
        "Databricks table, schema or pinned statement result is unavailable or changed",
    )
}
fn invalid_selector() -> Failure {
    Failure::invalid(
        "SELECTOR_INVALID",
        "Expected an approved Unity Catalog schema and managed Delta table",
    )
}

#[cfg(test)]
mod tests;
