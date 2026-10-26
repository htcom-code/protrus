use base64::Engine as _;
use protrus_runtime_wasm::request_db::DbFailure;
use serde_json::Value;

#[derive(Debug)]
pub(crate) enum Parameter {
    Null,
    Bool(bool),
    Integer(i64),
    Real(f64),
    Text(String),
    Bytes(Vec<u8>),
}

pub(crate) fn decode_parameters(bytes: &[u8]) -> Result<Vec<Parameter>, DbFailure> {
    let values: Value = serde_json::from_slice(bytes).map_err(invalid_parameters)?;
    let canonical = serde_json::to_vec(&values).map_err(invalid_parameters)?;
    if canonical != bytes {
        return Err(invalid_parameters("parameters are not canonical JSON"));
    }
    let values = values
        .as_array()
        .ok_or_else(|| invalid_parameters("parameters must be a JSON array"))?;
    values.iter().map(decode_parameter).collect()
}

fn decode_parameter(value: &Value) -> Result<Parameter, DbFailure> {
    match value {
        Value::Null => Ok(Parameter::Null),
        Value::Bool(value) => Ok(Parameter::Bool(*value)),
        Value::Number(value) => {
            if let Some(value) = value.as_i64() {
                Ok(Parameter::Integer(value))
            } else if value.as_u64().is_some() {
                Err(invalid_parameters(
                    "integer parameter exceeds signed 64-bit range",
                ))
            } else if let Some(value) = value.as_f64().filter(|value| value.is_finite()) {
                Ok(Parameter::Real(value))
            } else {
                Err(invalid_parameters("numeric parameter is unsupported"))
            }
        }
        Value::String(value) => Ok(Parameter::Text(value.clone())),
        Value::Object(object) if object.len() == 1 => {
            let Some(Value::String(encoded)) = object.get("$bytes") else {
                return Err(invalid_parameters(
                    "object parameter must contain only $bytes",
                ));
            };
            let decoded = base64::engine::general_purpose::STANDARD
                .decode(encoded)
                .map_err(invalid_parameters)?;
            if base64::engine::general_purpose::STANDARD.encode(&decoded) != *encoded {
                return Err(invalid_parameters("$bytes must use canonical Base64"));
            }
            Ok(Parameter::Bytes(decoded))
        }
        Value::Object(_) | Value::Array(_) => Err(invalid_parameters(
            "nested object and array parameters are unsupported",
        )),
    }
}

fn invalid_parameters(error: impl std::fmt::Display) -> DbFailure {
    DbFailure::new("invalid_parameters", &error.to_string())
}

macro_rules! bind_parameters {
    ($query:expr, $parameters:expr) => {{
        let mut query = $query;
        for parameter in $parameters {
            query = match parameter {
                crate::query::Parameter::Null => query.bind(Option::<String>::None),
                crate::query::Parameter::Bool(value) => query.bind(value),
                crate::query::Parameter::Integer(value) => query.bind(value),
                crate::query::Parameter::Real(value) => query.bind(value),
                crate::query::Parameter::Text(value) => query.bind(value),
                crate::query::Parameter::Bytes(value) => query.bind(value),
            };
        }
        query
    }};
}

pub(crate) use bind_parameters;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_json_parameter_types_are_decoded() {
        let parameters =
            decode_parameters(br#"[null,true,-12,1.25,"hello",{"$bytes":"aGVsbG8="}]"#).unwrap();
        assert!(matches!(parameters[0], Parameter::Null));
        assert!(matches!(parameters[1], Parameter::Bool(true)));
        assert!(matches!(parameters[2], Parameter::Integer(-12)));
        assert!(matches!(parameters[3], Parameter::Real(value) if value == 1.25));
        assert!(matches!(&parameters[4], Parameter::Text(value) if value == "hello"));
        assert!(matches!(&parameters[5], Parameter::Bytes(value) if value == b"hello"));
        assert!(decode_parameters(b"[]").unwrap().is_empty());
    }

    #[test]
    fn invalid_or_noncanonical_parameter_documents_are_rejected() {
        for bytes in [
            b"".as_slice(),
            b"[ 1]",
            b"{}",
            b"[[1]]",
            b"[18446744073709551615]",
            br#"[{"$bytes":"Zh=="}]"#,
            br#"[{"z":1,"a":2}]"#,
        ] {
            assert_eq!(
                decode_parameters(bytes).unwrap_err().code,
                "invalid_parameters"
            );
        }
    }
}
