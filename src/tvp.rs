//! Typed, buffered table-valued parameters.
//!
//! The table type must already exist in the connection's database. Columns are
//! positional and must describe that type; the builder does not query its schema.
//! It validates names, column metadata, row shape, and cell types before binding.
//! It does not replace server constraints or collation-dependent narrow-string
//! validation. Use [`crate::BulkInsert::send`] for a lazy, bounded-row-retention
//! load instead: TVPs retain all their rows, and binding clones the native value.
//! The bridge's eager prepared-statement API does not support TVPs on native
//! 0.4.0; ordinary, streamed, and compatibility queries do.

use mssql_tds::datatypes::column_values::SqlTime;
use mssql_tds::datatypes::sql_string::{EncodingType, SqlString};
use mssql_tds::datatypes::sql_tvp::{TvpColumnFlags, TvpTableData};

use crate::{DecimalParts, Error, Result, SqlType, ToSql};

pub use mssql_tds::datatypes::sql_tvp::{TvpColumnDef, TvpTypeName};

/// Builds a native `SqlType::Table` from explicitly typed columns and Rust values.
///
/// Numeric and temporal precision/scale use the native [`TvpColumnDef`] overrides.
/// SQL NULL cells keep their declared types. Empty tables are valid; nested TVPs,
/// legacy LOBs, UDTs, vectors, variants, and DEFAULT/order hints are not supported
/// by this builder. The low-level native types remain available for advanced use.
///
/// ```rust,no_run
/// use mssql_tiberius_bridge::{Client, Result, SqlType, TvpBuilder, TvpColumnDef, TvpTypeName};
///
/// # async fn example(client: &mut Client) -> Result<()> {
/// // CREATE TYPE dbo.ItemList AS TABLE (id int, note nvarchar(100));
/// let mut rows = TvpBuilder::new(
///     TvpTypeName::new(Some("dbo".into()), "ItemList".into()),
///     vec![
///         TvpColumnDef::new(SqlType::Int(None)),
///         TvpColumnDef::new(SqlType::NVarchar(None, 100)),
///     ],
/// )?;
/// rows.push_row(&[&1_i32, &"first"])?;
/// rows.push_row(&[&2_i32, &None::<String>])?;
/// let parameter = rows.build();
/// let result = client.query("SELECT id, note FROM @P1", &[&parameter]).await?;
/// # let _ = result;
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct TvpBuilder {
    name: TvpTypeName,
    data: TvpTableData,
}

impl TvpBuilder {
    /// Validate a local table type name and one to 1024 column definitions.
    ///
    /// Type/schema names are SQL identifiers, not SQL fragments. Cross-database
    /// TVP names are rejected. Column definitions use the same native types that
    /// serialize the final parameter, rather than a separate bridge type system.
    pub fn new(name: TvpTypeName, columns: Vec<TvpColumnDef>) -> Result<Self> {
        if name.db_name.is_some() {
            return Err(invalid("cross-database table types are not supported"));
        }
        validate_identifier(&name.type_name)?;
        if let Some(schema) = &name.schema_name {
            validate_identifier(schema)?;
        }
        if columns.is_empty() || columns.len() > 1024 {
            return Err(invalid("a table must have between 1 and 1024 columns"));
        }
        for (index, column) in columns.iter().enumerate() {
            validate_column(column)
                .map_err(|error| invalid(format!("column {}: {error}", index + 1)))?;
        }
        Ok(Self {
            name,
            data: TvpTableData::new(columns, Vec::new()),
        })
    }

    /// Append one validated row. A rejected row does not change the builder.
    ///
    /// Numeric aliases and sized/MAX strings or binary values are normalized to
    /// the declared column variant without changing their values. Integer widths
    /// are not coerced. Decimal/temporal rescaling must preserve the value exactly.
    pub fn push_row(&mut self, values: &[&dyn ToSql]) -> Result<&mut Self> {
        let row_number = self.data.rows.len() + 1;
        if values.len() != self.data.columns.len() {
            return Err(invalid(format!(
                "row {row_number} has {} values; expected {}",
                values.len(),
                self.data.columns.len()
            )));
        }
        let row = self
            .data
            .columns
            .iter()
            .zip(values)
            .enumerate()
            .map(|(index, (column, value))| {
                validate_cell(column, value.to_sql()).map_err(|error| {
                    invalid(format!("row {row_number}, column {}: {error}", index + 1))
                })
            })
            .collect::<Result<Vec<_>>>()?;
        self.data.rows.push(row);
        Ok(self)
    }

    /// Consume the builder into an input-only native table parameter.
    ///
    /// Binding it uses the bridge's [`ToSql`] implementation for [`SqlType`].
    /// Subsequent manual mutation of that low-level value bypasses these checks.
    pub fn build(self) -> SqlType {
        SqlType::Table(self.name, Some(self.data))
    }
}

fn invalid(message: impl std::fmt::Display) -> Error {
    Error::Conversion(format!("TVP: {message}"))
}

fn validate_identifier(value: &str) -> Result<()> {
    if value.is_empty() || value.contains('\0') || value.encode_utf16().count() > 128 {
        return Err(invalid(
            "type/schema names must contain 1 to 128 UTF-16 code units and no NUL",
        ));
    }
    Ok(())
}

fn numeric_metadata(column: &TvpColumnDef) -> Option<(u8, u8)> {
    match &column.column_type {
        SqlType::Decimal(value) | SqlType::Numeric(value) => Some((
            column
                .precision
                .or_else(|| value.as_ref().map(|value| value.precision))
                .unwrap_or(1),
            column
                .scale
                .or_else(|| value.as_ref().map(|value| value.scale))
                .unwrap_or(0),
        )),
        _ => None,
    }
}

fn temporal_value(value: &SqlType) -> Option<&SqlTime> {
    match value {
        SqlType::Time(value) => value.as_ref(),
        SqlType::DateTime2(value) => value.as_ref().map(|value| &value.time),
        SqlType::DateTimeOffset(value) => value.as_ref().map(|value| &value.datetime2.time),
        _ => None,
    }
}

fn temporal_scale(column: &TvpColumnDef) -> Option<u8> {
    match &column.column_type {
        SqlType::Time(_) | SqlType::DateTime2(_) | SqlType::DateTimeOffset(_) => Some(
            column
                .scale
                .or_else(|| temporal_value(&column.column_type).map(|time| time.scale))
                .unwrap_or(7),
        ),
        _ => None,
    }
}

fn validate_column(column: &TvpColumnDef) -> Result<()> {
    if !(column.flags - TvpColumnFlags::NULLABLE).is_empty() {
        return Err(invalid(
            "DEFAULT and unknown column flags are not supported",
        ));
    }
    match &column.column_type {
        SqlType::Table(..)
        | SqlType::Udt(..)
        | SqlType::Vector(..)
        | SqlType::Variant(_)
        | SqlType::Text(_)
        | SqlType::NText(_)
        | SqlType::Image(_) => return Err(invalid("unsupported column type")),
        SqlType::NVarchar(_, length) | SqlType::NChar(_, length)
            if !(1..=4000).contains(length) =>
        {
            return Err(invalid(
                "Unicode column length must be 1..=4000; use MAX otherwise",
            ));
        }
        SqlType::Varchar(_, length)
        | SqlType::Char(_, length)
        | SqlType::VarBinary(_, length)
        | SqlType::Binary(_, length)
            if !(1..=8000).contains(length) =>
        {
            return Err(invalid(
                "column byte length must be 1..=8000; use MAX otherwise",
            ));
        }
        _ => {}
    }
    if let Some((precision, scale)) = numeric_metadata(column) {
        if !(1..=38).contains(&precision) || scale > precision {
            return Err(invalid(
                "numeric precision must be 1..=38 and scale <= precision",
            ));
        }
    } else {
        if column.precision.is_some() {
            return Err(invalid(
                "precision is only valid for decimal/numeric columns",
            ));
        }
        match temporal_scale(column) {
            Some(scale) if scale > 7 => return Err(invalid("temporal scale must be 0..=7")),
            None if column.scale.is_some() => {
                return Err(invalid("scale requires a numeric or temporal column"));
            }
            _ => {}
        }
    }
    Ok(())
}

fn normalize_cell(column: &SqlType, cell: SqlType) -> SqlType {
    match (column, cell) {
        (SqlType::Decimal(_), SqlType::Numeric(value)) => SqlType::Decimal(value),
        (SqlType::Numeric(_), SqlType::Decimal(value)) => SqlType::Numeric(value),
        (
            SqlType::NVarchar(_, length),
            SqlType::NVarchar(value, _) | SqlType::NVarcharMax(value),
        ) => SqlType::NVarchar(value, *length),
        (SqlType::NVarcharMax(_), SqlType::NVarchar(value, _) | SqlType::NVarcharMax(value)) => {
            SqlType::NVarcharMax(value)
        }
        (
            SqlType::NChar(_, length),
            SqlType::NVarchar(value, _) | SqlType::NVarcharMax(value) | SqlType::NChar(value, _),
        ) => SqlType::NChar(value, *length),
        (SqlType::Varchar(_, length), SqlType::Varchar(value, _) | SqlType::VarcharMax(value)) => {
            SqlType::Varchar(value, *length)
        }
        (SqlType::VarcharMax(_), SqlType::Varchar(value, _) | SqlType::VarcharMax(value)) => {
            SqlType::VarcharMax(value)
        }
        (
            SqlType::Char(_, length),
            SqlType::Varchar(value, _) | SqlType::VarcharMax(value) | SqlType::Char(value, _),
        ) => SqlType::Char(value, *length),
        (
            SqlType::VarBinary(_, length),
            SqlType::VarBinary(value, _) | SqlType::VarBinaryMax(value),
        ) => SqlType::VarBinary(value, *length),
        (SqlType::VarBinaryMax(_), SqlType::VarBinary(value, _) | SqlType::VarBinaryMax(value)) => {
            SqlType::VarBinaryMax(value)
        }
        (
            SqlType::Binary(_, length),
            SqlType::VarBinary(value, _) | SqlType::VarBinaryMax(value) | SqlType::Binary(value, _),
        ) => SqlType::Binary(value, *length),
        (_, cell) => cell,
    }
}

fn validate_cell(column: &TvpColumnDef, cell: SqlType) -> Result<SqlType> {
    let mut cell = normalize_cell(&column.column_type, cell);
    if std::mem::discriminant(&cell) != std::mem::discriminant(&column.column_type) {
        return Err(invalid("value type does not match the column template"));
    }
    match &mut cell {
        SqlType::NVarchar(value, length) | SqlType::NChar(value, length) => {
            if let Some(value) = value
                && unicode_units(value)? > usize::from(*length)
            {
                return Err(invalid("value exceeds the declared UTF-16 column length"));
            }
        }
        SqlType::NVarcharMax(Some(value)) => {
            unicode_units(value)?;
        }
        SqlType::VarBinary(Some(value), length) | SqlType::Binary(Some(value), length)
            if value.len() > usize::from(*length) =>
        {
            return Err(invalid("value exceeds the declared binary column length"));
        }
        SqlType::Decimal(Some(value)) | SqlType::Numeric(Some(value)) => {
            if let Some((precision, scale)) = numeric_metadata(column) {
                rescale_decimal(value, precision, scale)?;
            }
        }
        SqlType::Real(Some(value)) if !value.is_finite() => {
            return Err(invalid("real values must be finite"));
        }
        SqlType::Float(Some(value)) if !value.is_finite() => {
            return Err(invalid("float values must be finite"));
        }
        _ => {}
    }
    if let (Some(scale), Some(time)) = (temporal_scale(column), temporal_value(&cell)) {
        // The native field counts 100-ns ticks despite its name.
        if time.scale > 7
            || time.time_nanoseconds >= 864_000_000_000
            || !time
                .time_nanoseconds
                .is_multiple_of(10_u64.pow(u32::from(7 - scale)))
        {
            return Err(invalid(
                "time value cannot be represented at the declared scale",
            ));
        }
    }
    Ok(cell)
}

fn unicode_units(value: &SqlString) -> Result<usize> {
    if let Some(bytes) = value.as_utf16_bytes() {
        let (units, remainder) = bytes.as_chunks::<2>();
        if !remainder.is_empty()
            || char::decode_utf16(units.iter().map(|unit| u16::from_le_bytes(*unit)))
                .any(|value| value.is_err())
        {
            return Err(invalid("Unicode value is not valid UTF-16"));
        }
        return Ok(units.len());
    }
    let (bytes, encoding) = value.clone().into_parts();
    if !matches!(encoding, EncodingType::Utf8) {
        return Err(invalid("Unicode values must use UTF-8 or UTF-16 encoding"));
    }
    let text = std::str::from_utf8(&bytes)
        .map_err(|error| invalid(format!("invalid UTF-8 value: {error}")))?;
    Ok(text.encode_utf16().count())
}

fn rescale_decimal(value: &mut DecimalParts, precision: u8, scale: u8) -> Result<()> {
    if !(1..=38).contains(&value.precision) || value.scale > value.precision {
        return Err(invalid("invalid numeric value precision/scale"));
    }
    let mut magnitude = value.magnitude();
    if magnitude >= 10_u128.pow(u32::from(value.precision)) {
        return Err(invalid("numeric value exceeds its own precision"));
    }
    if value.scale > scale {
        let factor = 10_u128.pow(u32::from(value.scale - scale));
        if !magnitude.is_multiple_of(factor) {
            return Err(invalid("numeric rescaling would discard fractional digits"));
        }
        magnitude /= factor;
    } else {
        magnitude = magnitude
            .checked_mul(10_u128.pow(u32::from(scale - value.scale)))
            .ok_or_else(|| invalid("numeric rescaling overflows"))?;
    }
    if magnitude >= 10_u128.pow(u32::from(precision)) {
        return Err(invalid("numeric value exceeds the declared precision"));
    }
    *value = DecimalParts::new(value.is_positive, precision, scale, magnitude);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn builder(columns: Vec<TvpColumnDef>) -> TvpBuilder {
        TvpBuilder::new(
            TvpTypeName::new(Some("dbo".into()), "Items".into()),
            columns,
        )
        .expect("valid table definition")
    }

    #[test]
    fn native_table_preserves_names_nulls_and_empty_rows() {
        let mut table = builder(vec![
            TvpColumnDef::new(SqlType::Int(None)),
            TvpColumnDef::new(SqlType::NVarcharMax(None)),
        ]);
        assert!(matches!(
            builder(vec![TvpColumnDef::new(SqlType::Int(None))]).build(),
            SqlType::Table(_, Some(data)) if data.rows.is_empty()
        ));
        table.push_row(&[&1_i32, &"text"]).expect("first row");
        table
            .push_row(&[&None::<i32>, &None::<String>])
            .expect("typed nulls");
        let value = table.build();
        assert_eq!(value.to_sql(), value);
        let (name, data) = match value {
            SqlType::Table(name, Some(data)) => Some((name, data)),
            _ => None,
        }
        .expect("builder returns a non-NULL table");
        assert_eq!(name.schema_name.as_deref(), Some("dbo"));
        assert_eq!(name.type_name, "Items");
        assert_eq!(data.rows.len(), 2);
        assert!(matches!(
            data.rows.last().expect("NULL row").as_slice(),
            [SqlType::Int(None), SqlType::NVarcharMax(None)]
        ));
    }

    #[test]
    fn rejected_shape_or_type_does_not_append_a_row() {
        let mut table = builder(vec![TvpColumnDef::new(SqlType::Int(None))]);
        assert!(matches!(table.push_row(&[]), Err(Error::Conversion(_))));
        let error = table.push_row(&[&"wrong type"]).expect_err("wrong type");
        assert!(error.to_string().contains("row 1, column 1"));
        table.push_row(&[&7_i32]).expect("valid row after errors");
        assert!(matches!(
            table.build(),
            SqlType::Table(_, Some(data)) if data.rows == vec![vec![SqlType::Int(Some(7))]]
        ));
    }

    #[test]
    fn schema_validation_rejects_bad_names_metadata_and_nested_types() {
        for name in ["", "with\0nul", &"x".repeat(129), &"\u{1f642}".repeat(65)] {
            assert!(matches!(
                TvpBuilder::new(
                    TvpTypeName::new(None, name.into()),
                    vec![TvpColumnDef::new(SqlType::Int(None))]
                ),
                Err(Error::Conversion(_))
            ));
        }
        let mut name = TvpTypeName::new(None, "Items".into());
        name.db_name = Some("other".into());
        assert!(matches!(
            TvpBuilder::new(name, vec![TvpColumnDef::new(SqlType::Int(None))]),
            Err(Error::Conversion(_))
        ));
        for columns in [
            Vec::new(),
            vec![TvpColumnDef::new(SqlType::Int(None)); 1025],
            vec![TvpColumnDef::new(SqlType::NVarchar(None, 4001))],
            vec![TvpColumnDef::new(SqlType::Binary(None, 0))],
            vec![TvpColumnDef::new(SqlType::Table(
                TvpTypeName::new(None, "Nested".into()),
                None,
            ))],
            vec![TvpColumnDef {
                precision: Some(39),
                ..TvpColumnDef::new(SqlType::Numeric(None))
            }],
            vec![TvpColumnDef {
                scale: Some(8),
                ..TvpColumnDef::new(SqlType::Time(None))
            }],
        ] {
            assert!(matches!(
                TvpBuilder::new(TvpTypeName::new(None, "Items".into()), columns),
                Err(Error::Conversion(_))
            ));
        }
    }

    #[test]
    fn sized_unicode_and_binary_validate_actual_payloads() {
        let mut table = builder(vec![
            TvpColumnDef::new(SqlType::NVarchar(None, 2)),
            TvpColumnDef::new(SqlType::VarBinary(None, 2)),
        ]);
        table
            .push_row(&[&"\u{1f642}", &vec![1_u8, 2]])
            .expect("two UTF-16 units");
        for (text, bytes) in [("\u{1f642}x", vec![]), ("x", vec![1_u8, 2, 3])] {
            assert!(matches!(
                table.push_row(&[&text, &bytes]),
                Err(Error::Conversion(_))
            ));
        }
        let malformed = SqlType::NVarchar(Some(SqlString::new(vec![0xff], EncodingType::Utf8)), 2);
        assert!(matches!(
            table.push_row(&[&malformed, &Vec::<u8>::new()]),
            Err(Error::Conversion(_))
        ));
    }

    #[test]
    fn decimal_aliases_rescale_exactly_without_overflow_or_truncation() {
        let mut table = builder(vec![TvpColumnDef {
            precision: Some(6),
            scale: Some(2),
            ..TvpColumnDef::new(SqlType::Decimal(None))
        }]);
        table
            .push_row(&[&rust_decimal::Decimal::new(1230, 3)])
            .expect("1.230 fits decimal(6,2)");
        for value in [
            DecimalParts::new(true, 4, 3, 1234),
            DecimalParts::new(true, 5, 0, 10000),
            DecimalParts::new(true, 38, 0, u128::MAX),
            DecimalParts::new(true, 38, 255, 1),
        ] {
            assert!(matches!(
                table.push_row(&[&SqlType::Numeric(Some(value))]),
                Err(Error::Conversion(_))
            ));
        }
        assert!(matches!(
            table.build(),
            SqlType::Table(_, Some(data))
                if data.rows == vec![vec![SqlType::Decimal(Some(
                    DecimalParts::new(true, 6, 2, 123)
                ))]]
        ));
    }

    #[test]
    fn temporal_rescaling_and_nonfinite_values_are_rejected_locally() {
        let mut table = builder(vec![
            TvpColumnDef {
                scale: Some(3),
                ..TvpColumnDef::new(SqlType::Time(None))
            },
            TvpColumnDef::new(SqlType::Float(None)),
        ]);
        let valid_time = SqlType::Time(Some(SqlTime {
            time_nanoseconds: 12_340_000,
            scale: 7,
        }));
        table.push_row(&[&valid_time, &1_f64]).expect("exact scale");
        let fractional = SqlType::Time(Some(SqlTime {
            time_nanoseconds: 12_340_001,
            scale: 7,
        }));
        assert!(matches!(
            table.push_row(&[&fractional, &1_f64]),
            Err(Error::Conversion(_))
        ));
        assert!(matches!(
            table.push_row(&[&valid_time, &f64::NAN]),
            Err(Error::Conversion(_))
        ));
    }
}
