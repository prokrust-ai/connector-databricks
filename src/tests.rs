use super::*;
use arrow::array::{Int32Array, Int64Array, RecordBatch, UInt64Array};
use arrow::ipc::writer::StreamWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use prokrust_connector_sdk::make_selector;
use serde_json::{Value, json};
use std::sync::Arc;

mod https;

const WORKSPACE: &str = "dbc-1234abcd-1234.cloud.databricks.com";
const STORAGE: &str = "example-results.s3.us-east-1.amazonaws.com";
const ID: &str = "01234567-1234-1234-1234-123456789abc";

fn example() -> Value {
    let doc: Value = serde_json::from_str(include_str!("../examples/retail.json")).unwrap();
    doc["spec"].clone()
}
fn binding() -> Value {
    let doc: Value = serde_json::from_str(include_str!("../examples/binding.json")).unwrap();
    doc["providerConfig"].clone()
}
fn config(spec: Value, bindings: Value, namespace: &str, key: u8) -> Result<Databricks> {
    Databricks::new(
        serde_json::from_value(spec).unwrap(),
        serde_json::from_value(bindings).unwrap(),
        namespace,
        [key; 32],
    )
}
fn source() -> Databricks {
    config(example(), binding(), "analytics", 7).unwrap()
}

#[test]
fn only_matching_installer_scopes_admit_credentials() {
    assert!(config(example(), binding(), "other", 7).is_err());
    let mut ambiguous = binding();
    ambiguous["bindings"]
        .as_array_mut()
        .unwrap()
        .push(binding()["bindings"][0].clone());
    assert!(config(example(), ambiguous, "analytics", 7).is_err());
    for (field, value) in [
        ("workspaceHost", json!("evil.cloud.databricks.com")),
        ("warehouseId", json!("fedcba9876543210")),
        ("schemas", json!(["restricted"])),
        ("catalog", json!("secret")),
        ("principal", json!("11111111-2222-3333-4444-555555555554")),
    ] {
        let mut spec = example();
        spec[field] = value;
        assert!(config(spec, binding(), "analytics", 7).is_err());
    }
    let admitted = |v: Value| {
        let mut bindings = binding();
        bindings["bindings"][0]["connection"] = v.clone();
        config(v, bindings, "analytics", 7).is_ok()
    };
    for (field, value) in [
        (
            "workspaceHost",
            json!("host.cloud.databricks.com@evil.example.org"),
        ),
        ("workspaceHost", json!("host.cloud.databricks.com:444")),
        ("workspaceHost", json!("localhost")),
        ("credentialsSecretRef", json!({"name":"reader"})),
        ("schemas", json!(["retail", "retail"])),
        ("schemas", json!(["../secret"])),
        ("catalog", json!("main;DROP")),
        ("authMode", json!("token")),
        ("authMode", json!("oauthM2M")),
        ("principal", json!("user@example.org")),
    ] {
        let mut spec = example();
        spec[field] = value;
        assert!(!admitted(spec));
    }
    let pat: Value = serde_json::from_str(include_str!("../examples/retail-pat.json")).unwrap();
    assert!(admitted(pat["spec"].clone()));
    let mut oauth = example();
    oauth["authMode"] = json!("oauthM2M");
    oauth["credentialsSecretRef"] = json!({"name":"reader"});
    assert!(admitted(oauth));
}

#[test]
fn discovery_selector_and_projection_scope() {
    let db = source();
    let schema = db.browse_schemas(1, b"").unwrap();
    let entry = &schema.entries[0];
    assert_eq!(entry.display_name, "retail");
    assert!(!entry.selectable);
    Databricks::schemas()
        .unwrap()
        .validate(&entry.selector)
        .unwrap();
    assert!(db.table_selector(&entry.selector).is_err());
    for v in [
        json!({"kind":"table","schema":"other","table":"invoices"}),
        json!({"kind":"table","schema":"retail","table":"invoices; DROP"}),
        json!({"kind":"table","schema":"retail","table":"../../invoices"}),
        json!({"kind":"table","schema":"retail","table":"invoices","filter":"all"}),
    ] {
        assert!(
            db.table_selector(&make_selector("v1", &v).unwrap())
                .is_err()
        )
    }
    let table: catalog::Table = serde_json::from_value(table()).unwrap();
    assert!(table.project(&["amount".into()]).is_ok());
    assert!(table.project(&["amount".into(), "amount".into()]).is_err());
    assert!(table.project(&["amount; SELECT".into()]).is_err());
}

fn table() -> Value {
    json!({"catalog_name":"main","schema_name":"retail","name":"invoices","table_type":"MANAGED","data_source_format":"DELTA","table_id":"demo-id","columns":[column()]})
}
fn column() -> Value {
    json!({"name":"amount","type_name":"INT","position":0,"nullable":true})
}
fn manifest(size: usize) -> Value {
    json!({"format":"ARROW_STREAM","schema":{"column_count":1,"columns":[column()]},
           "total_chunk_count":1,"total_row_count":3,"total_byte_count":size,"truncated":false,
           "chunks":[{"chunk_index":0,"row_offset":0,"row_count":3,"byte_count":size}]})
}
fn columns() -> Vec<Column> {
    serde_json::from_value(json!([column()])).unwrap()
}
fn chunk(size: u64) -> Chunk {
    Chunk {
        chunk_index: 0,
        row_offset: 0,
        row_count: 3,
        byte_count: size,
    }
}

#[test]
fn reject_truncation_missing_or_misaligned_chunks_and_schema_drift() {
    let layout = |v: Value| {
        serde_json::from_value::<statement::Manifest>(v)
            .unwrap()
            .layout(&columns())
    };
    assert_eq!(layout(manifest(100)).unwrap(), [chunk(100)]);
    for (path, value) in [
        ("/truncated", json!(true)),
        ("/schema/columns/0/type_name", json!("FLOAT")),
        ("/total_row_count", json!(4)),
        ("/total_byte_count", json!(99)),
        ("/chunks/0/row_offset", json!(1)),
        ("/chunks/0/byte_count", json!(0)),
        ("/chunks/0/chunk_index", json!(1)),
        ("/total_chunk_count", json!(2)),
    ] {
        let mut doc = manifest(100);
        *doc.pointer_mut(path).unwrap() = value;
        assert!(layout(doc).is_err())
    }
    let mut doc = manifest(0);
    doc["chunks"] = json!([]);
    doc["total_chunk_count"] = 0.into();
    doc["total_row_count"] = 0.into();
    assert!(layout(doc).unwrap().is_empty());
}

#[test]
fn pinned_handle_requires_the_issuing_connection_and_exact_partition() {
    let db = source();
    let mut s = Snapshot {
        version: 1,
        schema: "retail".into(),
        table: "invoices".into(),
        table_id: "demo-id".into(),
        projection: vec![],
        columns: columns(),
        statement_id: ID.into(),
        chunks: vec![
            chunk(123),
            Chunk {
                chunk_index: 1,
                row_offset: 3,
                ..chunk(100)
            },
        ],
        resolved: now().seconds,
    };
    let mut view = db.pin(&s).unwrap();
    assert!(source().open(&view).is_ok());
    assert!(
        config(example(), binding(), "analytics", 8)
            .unwrap()
            .open(&view)
            .is_err()
    );
    let mut partition = Partition {
        ordinal: 0,
        read_descriptor: partition_descriptor(&view, &s.chunks[0]).unwrap(),
        ..Default::default()
    };
    assert!(db.authorized_chunk(&view, &partition, &s).is_ok());
    partition.ordinal = 1;
    assert!(db.authorized_chunk(&view, &partition, &s).is_err());
    view.snapshot_descriptor[27] ^= 1;
    assert!(db.open(&view).is_err());
    s.resolved -= WINDOW_SECONDS + 5;
    assert!(db.open(&db.pin(&s).unwrap()).is_err());
}

#[test]
fn preserve_type_semantics_and_fail_on_unsupported_precision() {
    for (name, sql_type, expected) in [
        ("TIMESTAMP", "TIMESTAMP_NTZ", TypeKind::LocalDatetimeMicros),
        ("TIMESTAMP", "TIMESTAMP", TypeKind::TimestampMicrosUtc),
        ("DATE", "DATE", TypeKind::Date32),
        ("BOOLEAN", "BOOLEAN", TypeKind::Boolean),
        ("FLOAT", "FLOAT", TypeKind::Float64),
        ("STRING", "STRING", TypeKind::Utf8),
    ] {
        let mut c = columns().remove(0);
        c.type_name = name.into();
        c.type_text = sql_type.into();
        assert_eq!(c.logical_type().unwrap().kind.as_known(), Some(expected))
    }
    let mut c = columns().remove(0);
    c.type_name = "DECIMAL".into();
    c.type_precision = Some(38);
    c.type_scale = Some(8);
    assert_eq!(c.logical_type().unwrap().decimal_scale, Some(8));
    c.type_precision = Some(39);
    assert!(c.logical_type().is_err());
    c.type_name = "ARRAY".into();
    assert!(c.logical_type().is_err());
}

fn stream() -> Bytes {
    let input = RecordBatch::try_from_iter([(
        "amount",
        Arc::new(Int32Array::from(vec![Some(8), None, Some(8)])) as arrow::array::ArrayRef,
    )])
    .unwrap();
    let mut writer = StreamWriter::try_new(Vec::new(), &input.schema()).unwrap();
    writer.write(&input).unwrap();
    Bytes::from(writer.into_inner().unwrap())
}
fn read_parquet(data: Bytes) -> RecordBatch {
    ParquetRecordBatchReaderBuilder::try_new(data)
        .unwrap()
        .build()
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
}

#[test]
fn arrow_stream_widens_integers_and_writes_continuous_lineage() {
    let mut reader = arrow_data::reader(stream()).unwrap();
    let batch = arrow_data::normalize(reader.next().unwrap().unwrap(), &columns()).unwrap();
    let (bytes, lineage) = arrow_data::logical_pair(&batch, "table", 23).unwrap();
    let data = read_parquet(bytes);
    let values = data
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(values.iter().collect::<Vec<_>>(), [Some(8), None, Some(8)]);
    let rows = read_parquet(lineage);
    assert_eq!(
        rows.column(1)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .values(),
        &[23, 24, 25]
    );
    assert!(arrow_data::reader(Bytes::from_static(&[0xff; 8])).is_err());
    assert!(arrow_data::reader(stream().slice(..12)).is_err());
}

#[test]
fn storage_urls_are_exact_and_credential_isolated() {
    let db = source();
    assert!(
        db.api
            .storage_url(&format!("https://{STORAGE}/part?sig=example"))
            .is_ok()
    );
    for v in [
        format!("https://{WORKSPACE}/part?sig=example"),
        format!("https://user@{STORAGE}/part?sig=example"),
        format!("https://{STORAGE}.evil.example/part?sig=example"),
        format!("http://{STORAGE}/part?sig=example"),
        format!("https://{STORAGE}:444/part?sig=example"),
        format!("https://{STORAGE}/part"),
    ] {
        assert!(db.api.storage_url(&v).is_err())
    }
}

// Run against the public retail repository without copying fixture bytes into
// this source distribution. Databricks TIMESTAMP stores microseconds.
#[test]
#[ignore = "set PROKRUST_RETAIL_DIR to the datasets repository's uci-retail/v1"]
fn retail_arrow_round_trip() {
    use arrow::{
        array::ArrayRef,
        datatypes::{DataType as ArrowType, TimeUnit},
    };
    let dir = std::path::PathBuf::from(std::env::var_os("PROKRUST_RETAIL_DIR").unwrap());
    for (name, total) in [
        ("customers", 5852),
        ("products", 4619),
        ("invoices", 36594),
        ("invoice_lines", 766079),
    ] {
        let file = std::fs::File::open(dir.join(format!("{name}.parquet"))).unwrap();
        let input = ParquetRecordBatchReaderBuilder::try_new(file)
            .unwrap()
            .with_batch_size(8192)
            .build()
            .unwrap();
        let mut offset = 0;
        for batch in input {
            let batch = batch.unwrap();
            let mut projected = vec![];
            let mut columns = vec![];
            for (pos, (field, array)) in batch
                .schema()
                .fields()
                .iter()
                .zip(batch.columns())
                .enumerate()
            {
                let (kind, data): (&str, ArrayRef) = match field.data_type() {
                    ArrowType::Int64 => ("LONG", array.clone()),
                    ArrowType::Float64 => ("DOUBLE", array.clone()),
                    ArrowType::Utf8 | ArrowType::LargeUtf8 => ("STRING", array.clone()),
                    ArrowType::Timestamp(TimeUnit::Nanosecond, Some(_)) => {
                        let micros = arrow::compute::cast(
                            array,
                            &ArrowType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                        )
                        .unwrap();
                        let original = arrow::compute::cast(&micros, field.data_type()).unwrap();
                        assert_eq!(original.as_ref(), array.as_ref());
                        ("TIMESTAMP", micros)
                    }
                    unknown => panic!("unexpected type {unknown:?}"),
                };
                projected.push((field.name().to_owned(), data));
                columns.push(Column {
                    name: field.name().to_owned(),
                    type_name: kind.into(),
                    type_text: String::new(),
                    position: pos,
                    type_precision: None,
                    type_scale: None,
                    nullable: Some(field.is_nullable()),
                });
            }
            let source = RecordBatch::try_from_iter(projected).unwrap();
            let mut ipc = StreamWriter::try_new(Vec::new(), &source.schema()).unwrap();
            ipc.write(&source).unwrap();
            let decoded = arrow_data::reader(ipc.into_inner().unwrap().into())
                .unwrap()
                .next()
                .unwrap()
                .unwrap();
            let normalized = arrow_data::normalize(decoded, &columns).unwrap();
            let (parquet, lineage) = arrow_data::logical_pair(&normalized, name, offset).unwrap();
            let output = ParquetRecordBatchReaderBuilder::try_new(parquet)
                .unwrap()
                .with_batch_size(8192)
                .build()
                .unwrap()
                .next()
                .unwrap()
                .unwrap();
            assert_eq!(source.columns(), output.columns());
            let lineage = ParquetRecordBatchReaderBuilder::try_new(lineage)
                .unwrap()
                .with_batch_size(8192)
                .build()
                .unwrap()
                .next()
                .unwrap()
                .unwrap();
            let n = source.num_rows() as u64;
            assert!(
                lineage
                    .column(1)
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
                    .eq(offset..offset + n)
            );
            offset += n;
        }
        assert_eq!(offset, total);
        println!("{name} {offset}");
    }
}

#[test]
fn regional_result_storage_requires_exact_installer_pin() {
    let host = "us-west-2.storage.cloud.databricks.com";
    let link = format!("https://{host}/part?sig=example");
    assert!(source().api.storage_url(&link).is_err());
    let mut cfg = binding();
    cfg["bindings"][0]["storageHosts"] = json!([host]);
    let db = config(example(), cfg.clone(), "analytics", 7).unwrap();
    assert!(db.api.storage_url(&link).is_ok());
    assert!(
        db.api
            .storage_url(&link.replace("us-west-2", "us-east-1"))
            .is_err()
    );
    assert!(db.api.storage_url(&link.replace(host, STORAGE)).is_err());
    for forbidden in [
        "storage.cloud.databricks.com",
        "us-west-2.storage.cloud.databricks.com.example.org",
        "other.us-west-2.storage.cloud.databricks.com",
        "workspace.storage.cloud.databricks.com",
        "*.storage.cloud.databricks.com",
        WORKSPACE,
    ] {
        cfg["bindings"][0]["storageHosts"] = json!([forbidden]);
        assert!(config(example(), cfg.clone(), "analytics", 7).is_err());
    }
}
