use async_trait::async_trait;
use bytes::Bytes;
use prokrust_connector_sdk::{
    AttemptContext, Failure, Result, SourceDiscovery, make_selector, wire::*,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::HashSet;

use crate::{
    Databricks, changed, invalid_selector,
    transport::{Session, rejected},
};

const TABLES: &str = "/api/2.1/unity-catalog/tables";
const MAX_CURSOR: usize = 4096;

#[derive(Deserialize)]
struct TablePage {
    #[serde(default)]
    tables: Vec<Table>,
    next_page_token: Option<String>,
}

#[derive(Deserialize)]
pub(crate) struct Table {
    catalog_name: String,
    schema_name: String,
    name: String,
    table_type: String,
    data_source_format: Option<String>,
    #[serde(default)]
    pub(crate) table_id: String,
    #[serde(default)]
    columns: Vec<Column>,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub(crate) struct Column {
    pub name: String,
    pub type_name: String,
    pub type_precision: Option<u32>,
    pub type_scale: Option<u32>,
    pub position: usize,
    pub nullable: Option<bool>,
    #[serde(default)]
    pub type_text: String,
}

impl Column {
    pub fn logical_type(&self) -> Result<DataType> {
        let mut data = DataType::default();
        data.kind=match self.type_name.as_str(){
            "STRING"=>TypeKind::Utf8,
            "BYTE"|"SHORT"|"INT"|"LONG"=>TypeKind::Int64,
            "FLOAT"|"DOUBLE"=>TypeKind::Float64,
            "BOOLEAN"=>TypeKind::Boolean,
            "BINARY"=>TypeKind::Binary,
            "DATE"=>TypeKind::Date32,
            "TIMESTAMP_NTZ"=>TypeKind::LocalDatetimeMicros,
            "TIMESTAMP" if self.type_text.eq_ignore_ascii_case("TIMESTAMP_NTZ")=>TypeKind::LocalDatetimeMicros,
            "TIMESTAMP"=>TypeKind::TimestampMicrosUtc,
            "DECIMAL" if matches!((self.type_precision,self.type_scale),(Some(p @ 1..=38),Some(s)) if s<=p)=>{
                data.decimal_precision=self.type_precision;
                data.decimal_scale=self.type_scale;
                TypeKind::Decimal128
            }
            _=>return Err(Failure::invalid("SOURCE_TYPE_UNSUPPORTED","Unsupported Databricks column type or precision")),
        }.into();
        Ok(data)
    }
}

pub(crate) fn schema_for(columns: &[Column]) -> Result<RowSchema> {
    let mut schema = RowSchema::default();
    for col in columns {
        schema.fields.push(Field {
            name: col.name.clone(),
            nullable: col.nullable.ok_or_else(changed)?,
            r#type: col.logical_type()?.into(),
            ..Default::default()
        });
    }
    Ok(schema)
}

fn allowed_name(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 255
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

impl Table {
    fn native(&self) -> bool {
        self.table_type == "MANAGED" && self.data_source_format.as_deref() == Some("DELTA")
    }

    pub(crate) fn project(&self, fields: &[String]) -> Result<Vec<Column>> {
        let mut names = HashSet::new();
        if self.columns.is_empty()
            || self.columns.iter().enumerate().any(|(pos, col)| {
                col.position != pos
                    || !allowed_name(&col.name)
                    || !names.insert(col.name.to_ascii_lowercase())
            })
        {
            return Err(changed());
        }
        if fields.is_empty() {
            return Ok(self.columns.clone());
        }
        if fields.windows(2).any(|w| w[0] >= w[1]) {
            return Err(invalid_selector());
        }
        fields
            .iter()
            .map(|name| {
                self.columns
                    .iter()
                    .find(|c| &c.name == name)
                    .cloned()
                    .ok_or_else(|| {
                        Failure::invalid(
                            "SOURCE_PROJECTION_INVALID",
                            "Projection must name distinct table columns",
                        )
                    })
            })
            .collect()
    }
}

impl Session<'_> {
    pub(crate) async fn table(&self, schema: &str, name: &str) -> Result<Table> {
        let catalog = &self.source.config.catalog;
        let table: Table = self
            .get(&format!("{TABLES}/{catalog}.{schema}.{name}"), &[])
            .await?;
        if &table.catalog_name != catalog
            || table.schema_name != schema
            || table.name != name
            || !table.native()
            || !allowed_name(&table.table_id)
        {
            return Err(changed());
        }
        Ok(table)
    }

    pub(crate) async fn tables(
        &self,
        schema: &str,
        size: u32,
        cursor: &[u8],
    ) -> Result<BrowseSourcesResponse> {
        let catalog = &self.source.config.catalog;
        let limit = size.clamp(1, 50).to_string();
        let mut query = vec![
            ("catalog_name", catalog.as_str()),
            ("schema_name", schema),
            ("max_results", limit.as_str()),
            ("omit_columns", "true"),
        ];
        if !cursor.is_empty() {
            let token = std::str::from_utf8(cursor).map_err(|_| invalid_selector())?;
            if token.len() > MAX_CURSOR || token.contains(char::is_control) {
                return Err(invalid_selector());
            }
            query.push(("page_token", token));
        }
        let page: TablePage = self.get(TABLES, &query).await?;
        let next = page.next_page_token.unwrap_or_default();
        if page.tables.len() > size.min(50) as usize
            || next.len() > MAX_CURSOR
            || next.contains(char::is_control)
            || (!next.is_empty() && next.as_bytes() == cursor)
        {
            return Err(rejected());
        }
        let mut entries = vec![];
        for t in page.tables {
            if &t.catalog_name != catalog || t.schema_name != schema {
                return Err(changed());
            }
            if t.native() && allowed_name(&t.name) {
                entries.push(SourceEntry {
                    selector: make_selector(
                        "v1",
                        &json!({"kind":"table","schema":schema,"table":t.name}),
                    )?
                    .into(),
                    display_name: t.name,
                    category: "table".into(),
                    selectable: true,
                    ..Default::default()
                });
            }
        }
        Ok(BrowseSourcesResponse {
            entries,
            next_page_token: next.into_bytes(),
            ..Default::default()
        })
    }
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
enum Selection {
    Schema { schema: String },
    Table { schema: String, table: String },
}

impl Databricks {
    fn selection(&self, selector: &Selector) -> Result<Selection> {
        let value: Selection =
            serde_json::from_slice(&selector.canonical_json).map_err(|_| invalid_selector())?;
        let (schema, table) = match &value {
            Selection::Schema { schema } => (schema, None),
            Selection::Table { schema, table } => (schema, Some(table.as_str())),
        };
        if selector.schema_version != "v1"
            || !self.config.schemas.contains(schema)
            || !table.is_none_or(allowed_name)
        {
            return Err(invalid_selector());
        }
        Ok(value)
    }

    pub(crate) fn table_selector(&self, selector: &Selector) -> Result<(String, String)> {
        let Selection::Table { schema, table } = self.selection(selector)? else {
            return Err(invalid_selector());
        };
        Ok((schema, table))
    }

    pub(crate) fn browse_schemas(&self, size: u32, cursor: &[u8]) -> Result<BrowseSourcesResponse> {
        let names = &self.config.schemas;
        let start = if cursor.is_empty() {
            0
        } else {
            std::str::from_utf8(cursor)
                .ok()
                .and_then(|s| s.parse::<usize>().ok())
                .filter(|n| *n < names.len())
                .ok_or_else(invalid_selector)?
        };
        let end = names.len().min(start + size as usize);
        let mut entries = Vec::new();
        for schema in &names[start..end] {
            entries.push(SourceEntry {
                display_name: schema.clone(),
                category: "schema".into(),
                selector: make_selector("v1", &json!({"kind":"schema","schema":schema}))?.into(),
                selectable: false,
                ..Default::default()
            })
        }
        Ok(BrowseSourcesResponse {
            entries,
            next_page_token: if end < names.len() {
                end.to_string().into_bytes()
            } else {
                vec![]
            },
            ..Default::default()
        })
    }
}

#[async_trait]
impl SourceDiscovery for Databricks {
    async fn probe(&self, context: &AttemptContext) -> Result<ProbeConnectionResponse> {
        context.source_rows(0)?;
        let session = self.session(context).await?;
        session.tables(&self.config.schemas[0], 1, &[]).await?;
        session.probe_warehouse().await?;
        Ok(ProbeConnectionResponse {
            usable: true,
            ..Default::default()
        })
    }

    async fn browse(
        &self,
        parent: Option<&Selector>,
        page_size: u32,
        cursor: Bytes,
        context: &AttemptContext,
    ) -> Result<BrowseSourcesResponse> {
        context.source_rows(0)?;
        match parent.map(|s| self.selection(s)).transpose()? {
            None => self.browse_schemas(page_size, &cursor),
            Some(Selection::Schema { schema }) => {
                self.session(context)
                    .await?
                    .tables(&schema, page_size, &cursor)
                    .await
            }
            Some(Selection::Table { .. }) => Ok(BrowseSourcesResponse::default()),
        }
    }

    async fn inspect(
        &self,
        selector: &Selector,
        context: &AttemptContext,
    ) -> Result<InspectSourceResponse> {
        context.source_rows(0)?;
        let (schema, name) = self.table_selector(selector)?;
        let table = self.session(context).await?.table(&schema, &name).await?;
        let columns = table.project(&[])?;
        Ok(InspectSourceResponse {
            schema: schema_for(&columns)?.into(),
            detected_formats: vec!["parquet".into()],
            metadata: SourceMetadata {
                basis: "databricks-unity-catalog".into(),
                ..Default::default()
            }
            .into(),
            ..Default::default()
        })
    }
}
