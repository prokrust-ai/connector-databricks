use std::{io::Cursor, sync::Arc};

use crate::{catalog::Column, changed};
use arrow::array::{ArrayRef, RecordBatch, StringArray, UInt64Array};
use arrow::datatypes::{DataType as ArrowType, Field as ArrowField, Schema, TimeUnit};
use arrow::ipc::{reader::StreamReader, root_as_message};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use prokrust_connector_sdk::wire::TypeKind;
use prokrust_connector_sdk::{Failure, Result};

// Validate declared frame lengths before allowing StreamReader to allocate.
// The connector expects standard uncompressed Arrow IPC over HTTPS.
pub(crate) fn reader(bytes: Bytes) -> Result<StreamReader<Cursor<Bytes>>> {
    let mut data = bytes.as_ref();
    while !data.is_empty() {
        if data.starts_with(&[0xff; 4]) {
            data = &data[4..]
        }
        let (length, tail) = data.split_at_checked(4).ok_or_else(malformed_arrow)?;
        let size = u32::from_le_bytes(length.try_into().map_err(|_| malformed_arrow())?) as usize;
        if size == 0 {
            if !tail.is_empty() {
                return Err(malformed_arrow());
            }
            break;
        }
        let (header, body) = tail.split_at_checked(size).ok_or_else(malformed_arrow)?;
        let msg = root_as_message(header).map_err(|_| malformed_arrow())?;
        if msg.header_as_dictionary_batch().is_some()
            || msg.header_as_record_batch().is_some_and(|b| {
                b.compression().is_some() || !(0..=10_000_000).contains(&b.length())
            })
        {
            return Err(malformed_arrow());
        }
        data = body
            .get(msg.bodyLength() as usize..)
            .ok_or_else(malformed_arrow)?;
    }
    StreamReader::try_new(Cursor::new(bytes), None).map_err(|_| malformed_arrow())
}

pub(crate) fn normalize(batch: RecordBatch, columns: &[Column]) -> Result<RecordBatch> {
    if batch.num_columns() != columns.len() {
        return Err(changed());
    }
    let mut fields = Vec::new();
    let mut arrays: Vec<ArrayRef> = Vec::new();
    for ((field, array), column) in batch
        .schema()
        .fields()
        .iter()
        .zip(batch.columns())
        .zip(columns)
    {
        let nullable = column.nullable.ok_or_else(changed)?;
        if field.name() != &column.name || (!nullable && array.null_count() != 0) {
            return Err(changed());
        }
        let source = field.data_type();
        let logical = column.logical_type()?;
        let target = match (logical.kind.as_known(), source) {
            (Some(TypeKind::Boolean), ArrowType::Boolean) => ArrowType::Boolean,
            (
                Some(TypeKind::Int64),
                ArrowType::Int8 | ArrowType::Int16 | ArrowType::Int32 | ArrowType::Int64,
            ) => ArrowType::Int64,
            (Some(TypeKind::Float64), ArrowType::Float32 | ArrowType::Float64) => {
                ArrowType::Float64
            }
            (Some(TypeKind::Date32), ArrowType::Date32) => ArrowType::Date32,
            (Some(TypeKind::Utf8), ArrowType::Utf8 | ArrowType::LargeUtf8) => ArrowType::Utf8,
            (Some(TypeKind::Binary), ArrowType::Binary | ArrowType::LargeBinary) => {
                ArrowType::Binary
            }
            (
                Some(TypeKind::TimestampMicrosUtc),
                ArrowType::Timestamp(TimeUnit::Microsecond, _),
            ) => ArrowType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            (
                Some(TypeKind::LocalDatetimeMicros),
                ArrowType::Timestamp(TimeUnit::Microsecond, None),
            ) => source.clone(),
            (Some(TypeKind::Decimal128), ArrowType::Decimal128(precision, scale))
                if *scale >= 0
                    && logical.decimal_precision == Some(*precision as u32)
                    && logical.decimal_scale == Some(*scale as u32) =>
            {
                source.clone()
            }
            _ => return Err(changed()),
        };
        let output = if source == &target {
            array.clone()
        } else {
            arrow::compute::cast(array, &target).map_err(|_| malformed_arrow())?
        };
        if array.null_count() != output.null_count() {
            return Err(changed());
        }
        fields.push(ArrowField::new(&column.name, target, nullable));
        arrays.push(output);
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).map_err(|_| malformed_arrow())
}
pub(crate) fn logical_pair(
    batch: &RecordBatch,
    source_id: &str,
    offset: u64,
) -> Result<(Bytes, Bytes)> {
    let end = offset
        .checked_add(batch.num_rows() as u64)
        .ok_or_else(malformed_arrow)?;
    let lineage_schema = Arc::new(Schema::new(vec![
        ArrowField::new("source_id", ArrowType::Utf8, false),
        ArrowField::new("source_row", ArrowType::UInt64, false),
    ]));
    let lineage = RecordBatch::try_new(
        lineage_schema,
        vec![
            Arc::new(StringArray::from_iter_values(std::iter::repeat_n(
                source_id,
                batch.num_rows(),
            ))),
            Arc::new(UInt64Array::from_iter_values(offset..end)),
        ],
    )
    .map_err(|_| malformed_arrow())?;
    Ok((parquet(batch)?, parquet(&lineage)?))
}

fn parquet(batch: &RecordBatch) -> Result<Bytes> {
    let options = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(options))
        .map_err(|_| malformed_arrow())?;
    writer.write(batch).map_err(|_| malformed_arrow())?;
    writer
        .into_inner()
        .map(Bytes::from)
        .map_err(|_| malformed_arrow())
}

fn malformed_arrow() -> Failure {
    Failure::corrupted("Databricks Arrow schema or record batch is invalid")
}
