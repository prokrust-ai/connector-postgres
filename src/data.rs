//! Portable PostgreSQL projections and matching logical/physical schemas.
use arrow::array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int64Array,
    RecordBatch, StringArray, TimestampMicrosecondArray, UInt64Array,
};
use arrow::datatypes::{DataType as ArrowType, Field as ArrowField, Schema, TimeUnit};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use prokrust_connector_sdk::wire::{DataType, Field, RowSchema, TypeKind};
use prokrust_connector_sdk::{Failure, Result};
use serde::Serialize;
use std::sync::Arc;
use tokio_postgres::{Row, types::FromSqlOwned};

use crate::{Table, canonical, database::get, sha256_hex};

pub(crate) struct Metadata {
    pub oid: u32,
    pub node: u32,
    pub estimated_rows: Option<u64>,
    pub columns: Vec<Column>,
}

#[derive(Serialize)]
pub(crate) struct Column {
    name: String,
    oid: u32,
    modifier: i32,
    nullable: bool,
    kind: Kind,
}

#[derive(Clone, Copy, Serialize)]
enum Kind {
    Bool,
    Int,
    Float,
    Text,
    Binary,
    Date,
    Local,
    Utc,
    Decimal(u8, u8),
}

impl Column {
    pub fn new(name: String, oid: u32, modifier: i32, nullable: bool) -> Result<Self> {
        // Match built-in type OIDs only. A user-defined type may have the
        // same name and supply its own casts or output functions.
        let kind = match oid {
            16 => Kind::Bool,
            20 | 21 | 23 => Kind::Int,
            700 | 701 => Kind::Float,
            25 | 1043 | 2950 => Kind::Text,
            17 => Kind::Binary,
            1082 => Kind::Date,
            1114 => Kind::Local,
            1184 => Kind::Utc,
            1700 if modifier >= 4 => {
                let flags = modifier - 4;
                let precision = flags >> 16;
                let scale = flags & 0x7ff;
                if !(1..=38).contains(&precision) || scale > precision {
                    return Err(unsupported());
                }
                Kind::Decimal(precision as u8, scale as u8)
            }
            _ => return Err(unsupported()),
        };
        Ok(Self {
            name,
            oid,
            modifier,
            nullable,
            kind,
        })
    }

    fn types(&self) -> (DataType, ArrowType) {
        let mut logical = DataType::default();
        let (kind, physical) = match self.kind {
            Kind::Bool => (TypeKind::Boolean, ArrowType::Boolean),
            Kind::Int => (TypeKind::Int64, ArrowType::Int64),
            Kind::Float => (TypeKind::Float64, ArrowType::Float64),
            Kind::Text => (TypeKind::Utf8, ArrowType::Utf8),
            Kind::Binary => (TypeKind::Binary, ArrowType::Binary),
            Kind::Date => (TypeKind::Date32, ArrowType::Date32),
            Kind::Local => (
                TypeKind::LocalDatetimeMicros,
                ArrowType::Timestamp(TimeUnit::Microsecond, None),
            ),
            Kind::Utc => (
                TypeKind::TimestampMicrosUtc,
                ArrowType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            ),
            Kind::Decimal(p, s) => {
                logical.decimal_precision = Some(u32::from(p));
                logical.decimal_scale = Some(u32::from(s));
                (TypeKind::Decimal128, ArrowType::Decimal128(p, s as i8))
            }
        };
        logical.kind = kind.into();
        (logical, physical)
    }

    fn reference(&self) -> String {
        format!("t.\"{}\"", self.name)
    }

    fn expression(&self) -> String {
        let value = self.reference();
        match self.kind {
            Kind::Int => format!("{value}::bigint"),
            Kind::Float => format!("{value}::double precision"),
            Kind::Text => format!("CASE WHEN lim.fits THEN {value}::text END"),
            Kind::Binary => format!("CASE WHEN lim.fits THEN {value} END"),
            Kind::Date => format!("({value} - DATE '1970-01-01')"),
            // PostgreSQL 14+ EXTRACT returns exact NUMERIC seconds.
            Kind::Utc | Kind::Local => format!("(extract(epoch from {value}) * 1000000)::bigint"),
            Kind::Decimal(..) => format!("{value}::text"),
            Kind::Bool => value,
        }
    }

    fn array(&self, rows: &[Row], index: usize) -> Result<ArrayRef> {
        fn values<T: FromSqlOwned>(rows: &[Row], index: usize) -> Result<Vec<Option<T>>> {
            rows.iter().map(|row| get(row, index)).collect()
        }
        Ok(match self.kind {
            Kind::Bool => Arc::new(BooleanArray::from(values::<bool>(rows, index)?)),
            Kind::Int => Arc::new(Int64Array::from(values::<i64>(rows, index)?)),
            Kind::Float => Arc::new(Float64Array::from(values::<f64>(rows, index)?)),
            Kind::Date => Arc::new(Date32Array::from(values::<i32>(rows, index)?)),
            Kind::Local => Arc::new(TimestampMicrosecondArray::from(values::<i64>(rows, index)?)),
            Kind::Utc => Arc::new(
                TimestampMicrosecondArray::from(values::<i64>(rows, index)?).with_timezone("UTC"),
            ),
            Kind::Text => Arc::new(StringArray::from(values::<String>(rows, index)?)),
            Kind::Binary => Arc::new(BinaryArray::from_iter(values::<Vec<u8>>(rows, index)?)),
            Kind::Decimal(p, s) => {
                let decimals = values::<String>(rows, index)?
                    .iter()
                    .map(|v| v.as_deref().map(|v| decimal(v, p, s)).transpose())
                    .collect::<Result<Vec<_>>>()?;
                Arc::new(
                    Decimal128Array::from(decimals)
                        .with_precision_and_scale(p, s as i8)
                        .map_err(|_| unsupported())?,
                )
            }
        })
    }
}

fn decimal(value: &str, precision: u8, scale: u8) -> Result<i128> {
    let raw = value.strip_prefix('-').unwrap_or(value);
    let (whole, fraction) = raw.split_once('.').unwrap_or((raw, ""));
    if whole.is_empty()
        || fraction.len() != usize::from(scale)
        || whole.trim_start_matches('0').len() + fraction.len() > usize::from(precision)
        || !whole
            .bytes()
            .chain(fraction.bytes())
            .all(|b| b.is_ascii_digit())
    {
        return Err(unsupported());
    }
    value.replace('.', "").parse().map_err(|_| unsupported())
}

impl Metadata {
    pub fn digest(&self) -> Result<String> {
        Ok(sha256_hex(&canonical(&(
            self.oid,
            self.node,
            &self.columns,
        ))?))
    }

    pub fn schema(&self) -> RowSchema {
        RowSchema {
            fields: self
                .columns
                .iter()
                .map(|c| Field {
                    name: c.name.clone(),
                    nullable: c.nullable,
                    r#type: c.types().0.into(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
    }

    pub fn sql(&self, table: &Table) -> Result<String> {
        let mut costs = vec!["0::bigint".to_owned()];
        for col in &self.columns {
            if !crate::identifier(&col.name) {
                return Err(crate::invalid_selection());
            }
            match col.kind {
                Kind::Binary => {
                    costs.push(format!("coalesce(octet_length({}),0)", col.reference()))
                }
                Kind::Text => costs.push(format!(
                    "coalesce(octet_length({}::text),0)",
                    col.reference()
                )),
                _ => {}
            }
        }
        let fields = self
            .columns
            .iter()
            .map(Column::expression)
            .collect::<Vec<_>>()
            .join(",");
        // Bound variable fields on the server, before a huge DataRow can
        // reach the driver. Fail the entire attempt on a false marker.
        Ok(format!(
            "SELECT lim.fits,{fields} FROM ONLY {} AS t \
            CROSS JOIN LATERAL (SELECT ({}) <= 1048576 AS fits OFFSET 0) AS lim ORDER BY t.ctid",
            table.sql()?,
            costs.join("+")
        ))
    }

    pub fn batch(&self, rows: &[Row]) -> Result<RecordBatch> {
        let schema = Schema::new(
            self.columns
                .iter()
                .map(|col| ArrowField::new(&col.name, col.types().1, col.nullable))
                .collect::<Vec<_>>(),
        );
        let arrays = self
            .columns
            .iter()
            .enumerate()
            .map(|(i, col)| col.array(rows, i + 1))
            .collect::<Result<Vec<_>>>()?;
        RecordBatch::try_new(Arc::new(schema), arrays).map_err(|_| malformed_arrow())
    }
}

fn unsupported() -> Failure {
    Failure::invalid(
        "SOURCE_TYPE_UNSUPPORTED",
        "PostgreSQL field or value has no lossless supported representation",
    )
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
    Failure::corrupted("invalid PostgreSQL Arrow or Parquet output")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimal_values_keep_exact_scale_and_reject_overflow() {
        assert_eq!(decimal("-0.05", 2, 2).unwrap(), -5);
        assert_eq!(
            decimal("12345678901234567890123456789012345678", 38, 0).unwrap(),
            12345678901234567890123456789012345678
        );
        for value in ["NaN", "Infinity", "1e2", "2.000", "2000.5", "90000.00"] {
            assert!(decimal(value, 6, 2).is_err());
        }
        assert!(Column::new("price".into(), 1700, -1, false).is_err());
        assert!(Column::new("price".into(), 1700, 4 + (39 << 16), false).is_err());
        assert!(Column::new("tags".into(), 1009, -1, false).is_err());
    }

    #[test]
    fn generated_sql_quotes_identifiers_and_rejects_unsafe_names() {
        let metadata = Metadata {
            oid: 1,
            node: 2,
            estimated_rows: None,
            columns: vec![Column::new("select".into(), 20, -1, false).unwrap()],
        };
        let mut table = Table {
            schema: "CamelCase".into(),
            table: "order".into(),
        };
        let sql = metadata.sql(&table).unwrap();
        assert!(sql.contains("t.\"select\"::bigint"));
        assert!(sql.contains("FROM ONLY \"CamelCase\".\"order\""));
        assert!(sql.ends_with("ORDER BY t.ctid"));
        table.table = "a.b".into();
        assert!(metadata.sql(&table).is_err());
    }
}
