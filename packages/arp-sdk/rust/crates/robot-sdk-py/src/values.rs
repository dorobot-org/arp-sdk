//! Representation only: semantic validation is owned by robot-model.
use pyo3::{
    prelude::*,
    types::{PyBool, PyDict, PyFloat, PyInt, PyList, PyString},
};
use robot_model::SdkError;
use serde_json::{Map, Number, Value};

fn uint_field(key: &str) -> bool {
    matches!(
        key,
        "sequence"
            | "control_epoch"
            | "expected_epoch"
            | "event_seq"
            | "value_ns"
            | "uncertainty_ns"
            | "max_age_ns"
            | "budget_ns"
            | "heartbeat_interval_ns"
            | "expires_at_ns"
            | "hard_deadline_ns"
            | "valid_until_ns"
            // robot-exec/2 arm stop evidence
            | "first_seq"
            | "last_seq"
            | "samples"
            | "max_gap_ns"
            // robot-exec/2 measured results (arm_controller_contract 1.2 source sample)
            | "seq"
            // robot-exec/2 continuous vla_policy fields (Tier A/B)
            | "cloud_timeout_ms"
            | "chunks_accepted"
            | "chunks_dropped"
            | "safe_hold_count"
    )
}
fn opaque(key: &str) -> bool {
    matches!(key, "input_schema" | "result_schema")
}
pub fn from_python(obj: &Bound<'_, PyAny>) -> Result<Value, SdkError> {
    from_value(obj, false, 0)
}
fn from_value(obj: &Bound<'_, PyAny>, raw: bool, depth: usize) -> Result<Value, SdkError> {
    if depth > 64 {
        return Err(SdkError::invalid("Python value is too deeply nested"));
    }
    let bad = |e: PyErr| SdkError::invalid(e.to_string());
    if obj.is_none() {
        return Ok(Value::Null);
    }
    if obj.is_instance_of::<PyBool>() {
        return Ok(Value::Bool(obj.extract().map_err(bad)?));
    }
    if obj.is_instance_of::<PyInt>() {
        if let Ok(v) = obj.extract::<i64>() {
            return Ok(v.into());
        }
        return obj.extract::<u64>().map(Value::from).map_err(bad);
    }
    if obj.is_instance_of::<PyFloat>() {
        let f = obj.extract::<f64>().map_err(bad)?;
        return Number::from_f64(f)
            .map(Value::Number)
            .ok_or_else(|| SdkError::invalid("float must be finite"));
    }
    if obj.is_instance_of::<PyString>() {
        return Ok(Value::String(obj.extract().map_err(bad)?));
    }
    if let Ok(dict) = obj.cast::<PyDict>() {
        let mut result = Map::new();
        for (k, v) in dict.iter() {
            let key = k.extract::<String>().map_err(bad)?;
            let value = if !raw && uint_field(&key) {
                if !v.is_instance_of::<PyInt>() || v.is_instance_of::<PyBool>() {
                    return Err(SdkError::invalid(format!("{key} must be a uint64 integer")));
                }
                Value::String(v.extract::<u64>().map_err(bad)?.to_string())
            } else {
                from_value(&v, raw || opaque(&key), depth + 1)?
            };
            result.insert(key, value);
        }
        return Ok(Value::Object(result));
    }
    if let Ok(list) = obj.cast::<PyList>() {
        return list
            .iter()
            .map(|v| from_value(&v, raw, depth + 1))
            .collect::<Result<Vec<_>, _>>()
            .map(Value::Array);
    }
    Err(SdkError::invalid("expected a JSON value"))
}
pub fn to_python(py: Python<'_>, value: &Value) -> PyResult<Py<PyAny>> {
    to_value(py, value, false)
}
fn to_value(py: Python<'_>, value: &Value, raw: bool) -> PyResult<Py<PyAny>> {
    Ok(match value {
        Value::Null => py.None(),
        Value::Bool(v) => v.into_pyobject(py)?.to_owned().into_any().unbind(),
        Value::Number(v) => {
            if let Some(n) = v.as_u64() {
                n.into_pyobject(py)?.into_any().unbind()
            } else if let Some(n) = v.as_i64() {
                n.into_pyobject(py)?.into_any().unbind()
            } else {
                v.as_f64().unwrap().into_pyobject(py)?.into_any().unbind()
            }
        }
        Value::String(v) => v.into_pyobject(py)?.into_any().unbind(),
        Value::Array(a) => {
            let list = PyList::empty(py);
            for v in a {
                list.append(to_value(py, v, raw)?)?;
            }
            list.into_any().unbind()
        }
        Value::Object(o) => {
            let dict = PyDict::new(py);
            for (key, v) in o {
                if !raw && uint_field(key) {
                    if let Some(s) = v.as_str() {
                        if let Ok(n) = s.parse::<u64>() {
                            dict.set_item(key, n)?;
                            continue;
                        }
                    }
                }
                dict.set_item(key, to_value(py, v, raw || opaque(key))?)?;
            }
            dict.into_any().unbind()
        }
    })
}
pub fn error(py: Python<'_>, err: SdkError) -> PyErr {
    let name = match err.code.as_str() {
        "WAIT_TIMEOUT" => "WaitTimeout",
        "FORKED_CLIENT" => "ForkedClientError",
        "INTERNAL_ERROR" => "InternalError",
        _ => "SdkError",
    };
    let make = || -> PyResult<PyErr> {
        let cls = py.import("arp_sdk.errors")?.getattr(name)?;
        let instance = cls.call1((err.detail.clone(),))?;
        let fields = serde_json::to_value(&err).expect("error serializable");
        for (k, v) in fields.as_object().unwrap() {
            instance.setattr(k.as_str(), to_python(py, v)?)?;
        }
        Ok(PyErr::from_value(instance))
    };
    make().unwrap_or_else(|e| e)
}
/// The callback transport deals in wire envelopes, including decimal-string uint64.
pub fn wire_to_python(py: Python<'_>, value: &Value) -> PyResult<Py<PyAny>> {
    to_value(py, value, true)
}
pub fn wire_from_python(value: &Bound<'_, PyAny>) -> Result<Value, SdkError> {
    from_value(value, true, 0)
}
