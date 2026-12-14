use crate::open::decoder::Scalar;
use serde::{ser::SerializeStruct, Serialize, Serializer};

// CSV accepts native NaN and infinities, which JSON numbers cannot represent.
// Preserve the existing scalar tag and encode these three values explicitly.
pub(super) fn scalar<S: Serializer>(value: &Scalar, serializer: S) -> Result<S::Ok, S::Error> {
    let (kind, number) = match value {
        Scalar::Float32(number) if !number.is_finite() => ("float32", f64::from(*number)),
        Scalar::Float64(number) if !number.is_finite() => ("float64", *number),
        _ => return value.serialize(serializer),
    };
    let text = if number.is_nan() {
        "NaN"
    } else if number.is_sign_negative() {
        "-Inf"
    } else {
        "+Inf"
    };
    let mut output = serializer.serialize_struct("Scalar", 2)?;
    output.serialize_field("kind", kind)?;
    output.serialize_field("value", text)?;
    output.end()
}
