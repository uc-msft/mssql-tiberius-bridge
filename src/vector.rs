//! SQL Server vector type support.

use mssql_tds::datatypes::column_values::ColumnValues;
use mssql_tds::datatypes::sql_vector::{SqlVector, VectorData};
use mssql_tds::datatypes::sqltypes::SqlType;

use crate::error::{Error, Result};
use crate::query::ToSql;
use crate::row::FromSql;

pub use mssql_tds::datatypes::sqldatatypes::VectorBaseType;

/// A validated native SQL Server vector, retaining its element type and shape.
///
/// Float16 values are supplied and read as `f32`, but sent as IEEE binary16.
/// Construction rejects NaN, infinity, magnitudes above 65504 for float16, and
/// invalid dimension counts (1..=1998 for float32, 1..=3996 for float16).
/// Normal binary16 rounding and underflow to zero still occur on the wire.
///
/// Use [`Self::null`] for a typed SQL NULL with explicit dimensions. There is
/// intentionally no `Default`: an unshaped `None::<VectorValue>` cannot retain
/// the destination's vector type.
///
/// ```rust
/// use mssql_tiberius_bridge::{VectorBaseType, VectorValue};
///
/// let embedding = VectorValue::try_from_f16(vec![1.0, -2.0])?;
/// let missing = VectorValue::null(2, VectorBaseType::Float16)?;
/// # Ok::<(), mssql_tiberius_bridge::Error>(())
/// ```
///
/// ```compile_fail
/// use mssql_tiberius_bridge::{ToSql, VectorValue};
///
/// let unshaped: Option<VectorValue> = None;
/// let _ = unshaped.to_sql();
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct VectorValue {
    value: Option<SqlVector>,
    dimension_count: u16,
    base_type: VectorBaseType,
}

impl VectorValue {
    /// Validate float32 elements and construct a native float32 parameter.
    pub fn try_from_f32(dimensions: Vec<f32>) -> Result<Self> {
        Self::from_dimensions(dimensions, VectorBaseType::Float32)
    }

    /// Validate float16 range and construct a native float16 parameter.
    ///
    /// Requires negotiated vector V2 support when sent to SQL Server.
    pub fn try_from_f16(dimensions: Vec<f32>) -> Result<Self> {
        Self::from_dimensions(dimensions, VectorBaseType::Float16)
    }

    /// Construct a typed SQL NULL without losing its dimension count or base type.
    pub fn null(dimension_count: u16, base_type: VectorBaseType) -> Result<Self> {
        Self::validate_dimension_count(usize::from(dimension_count), base_type)?;
        Ok(Self {
            value: None,
            dimension_count,
            base_type,
        })
    }

    /// Borrow the elements, or return `None` for a typed SQL NULL.
    pub fn as_f32(&self) -> Option<&[f32]> {
        self.value.as_ref().and_then(SqlVector::as_f32)
    }

    /// The declared number of dimensions, including for a typed NULL.
    pub fn dimension_count(&self) -> u16 {
        self.dimension_count
    }

    /// The SQL element type, not the in-memory `f32` representation.
    pub fn base_type(&self) -> VectorBaseType {
        self.base_type
    }

    fn validate_dimension_count(count: usize, base_type: VectorBaseType) -> Result<()> {
        if count == 0 || count > usize::from(base_type.max_dimensions()) {
            return Err(Error::Conversion(format!(
                "Vector dimension count {count} must be in 1..={} for {base_type:?}",
                base_type.max_dimensions()
            )));
        }
        Ok(())
    }

    fn from_dimensions(dimensions: Vec<f32>, base_type: VectorBaseType) -> Result<Self> {
        Self::validate_dimension_count(dimensions.len(), base_type)?;
        for (index, value) in dimensions.iter().enumerate() {
            if !value.is_finite() || (base_type == VectorBaseType::Float16 && value.abs() > 65504.0)
            {
                return Err(Error::Conversion(format!(
                    "Vector element at index {index} is not finite or is outside the {base_type:?} range"
                )));
            }
        }
        let value = match base_type {
            VectorBaseType::Float32 => SqlVector::try_from_f32(dimensions)?,
            VectorBaseType::Float16 => SqlVector::try_from_f16(dimensions)?,
        };
        Ok(Self {
            dimension_count: value.dimension_count(),
            base_type,
            value: Some(value),
        })
    }
}

impl<'a> FromSql<'a> for VectorValue {
    fn from_sql(val: &'a ColumnValues) -> Option<Self> {
        match val {
            ColumnValues::Vector(vector) => match (&vector.data, vector.base_type()) {
                (VectorData::Float32(values), VectorBaseType::Float32) => {
                    Self::try_from_f32(values.clone()).ok()
                }
                (VectorData::Float16(values), VectorBaseType::Float16) => {
                    Self::try_from_f16(values.clone()).ok()
                }
                _ => None,
            },
            _ => None,
        }
    }
}

impl ToSql for VectorValue {
    fn to_sql(&self) -> SqlType {
        SqlType::Vector(self.value.clone(), self.dimension_count, self.base_type)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_binding_and_read_preserve_both_base_types() {
        for base_type in [VectorBaseType::Float32, VectorBaseType::Float16] {
            let dimensions = vec![1.0, -2.0, 3.0];
            let value = match base_type {
                VectorBaseType::Float32 => SqlVector::try_from_f32(dimensions.clone()),
                VectorBaseType::Float16 => SqlVector::try_from_f16(dimensions.clone()),
            }
            .expect("native vector");
            let vector = VectorValue::from_dimensions(dimensions, base_type).expect("valid vector");
            assert_eq!(
                vector.to_sql(),
                SqlType::Vector(Some(value.clone()), 3, base_type)
            );
            let decoded =
                VectorValue::from_sql(&ColumnValues::Vector(value)).expect("native vector decodes");
            assert_eq!(decoded, vector);
            assert_eq!(decoded.base_type(), base_type);
            assert_eq!(decoded.dimension_count(), 3);
            assert_eq!(decoded.as_f32(), Some([1.0, -2.0, 3.0].as_slice()));
        }
    }

    #[test]
    fn invalid_elements_and_dimension_counts_are_errors_not_nulls() {
        for base_type in [VectorBaseType::Float32, VectorBaseType::Float16] {
            for value in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
                assert!(matches!(
                    VectorValue::from_dimensions(vec![value], base_type),
                    Err(Error::Conversion(_))
                ));
            }
            for count in [0, usize::from(base_type.max_dimensions()) + 1, 65536] {
                assert!(matches!(
                    VectorValue::from_dimensions(vec![0.0; count], base_type),
                    Err(Error::Conversion(_))
                ));
            }
            VectorValue::from_dimensions(
                vec![0.0; usize::from(base_type.max_dimensions())],
                base_type,
            )
            .expect("maximum dimension count");
        }
        for value in [65505.0, -65505.0, f32::MAX] {
            assert!(matches!(
                VectorValue::try_from_f16(vec![value]),
                Err(Error::Conversion(_))
            ));
        }
        VectorValue::try_from_f16(vec![-65504.0, 65504.0, f32::MIN_POSITIVE])
            .expect("finite float16 bounds and underflow");
        VectorValue::try_from_f32(vec![f32::MIN, f32::MAX]).expect("finite float32 bounds");
    }

    #[test]
    fn typed_nulls_keep_their_shape_and_reject_invalid_dimensions() {
        for base_type in [VectorBaseType::Float32, VectorBaseType::Float16] {
            let value = VectorValue::null(3, base_type).expect("valid dimensions");
            assert!(matches!(
                value.to_sql(),
                SqlType::Vector(None, 3, actual) if actual == base_type
            ));
            assert!(value.as_f32().is_none());
            VectorValue::null(0, base_type).expect_err("unshaped null");
            VectorValue::null(base_type.max_dimensions() + 1, base_type)
                .expect_err("oversized null");
        }
        assert!(VectorValue::from_sql(&ColumnValues::Null).is_none());
        assert!(VectorValue::from_sql(&ColumnValues::Int(42)).is_none());
    }
}
