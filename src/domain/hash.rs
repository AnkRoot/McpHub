use serde_json::{Number, Value};
use sha2::{Digest, Sha256};

pub fn short_hash(input: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(input.as_bytes());
    let digest = hasher.finalize();
    hex::encode(&digest[..8])
}

pub fn sha256_hex(input: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(input);
    format!("sha256:{}", hex::encode(hasher.finalize()))
}

pub fn stable_json_hash(value: &Value) -> String {
    let mut canonical = Vec::new();
    write_stable_json(value, &mut canonical);
    sha256_hex(&canonical)
}

fn write_stable_json(value: &Value, out: &mut Vec<u8>) {
    match value {
        Value::Null => out.extend_from_slice(b"null"),
        Value::Bool(true) => out.extend_from_slice(b"true"),
        Value::Bool(false) => out.extend_from_slice(b"false"),
        Value::Number(number) => write_number(number, out),
        Value::String(text) => out.extend_from_slice(
            serde_json::to_string(text)
                .expect("serializing JSON string should not fail")
                .as_bytes(),
        ),
        Value::Array(values) => {
            out.push(b'[');
            for (index, item) in values.iter().enumerate() {
                if index > 0 {
                    out.push(b',');
                }
                write_stable_json(item, out);
            }
            out.push(b']');
        }
        Value::Object(object) => {
            out.push(b'{');
            let mut first = true;
            let mut keys: Vec<_> = object.keys().collect();
            keys.sort();
            for key in keys {
                if !first {
                    out.push(b',');
                }
                first = false;
                out.extend_from_slice(
                    serde_json::to_string(key)
                        .expect("serializing JSON object key should not fail")
                        .as_bytes(),
                );
                out.push(b':');
                write_stable_json(&object[key], out);
            }
            out.push(b'}');
        }
    }
}

fn write_number(number: &Number, out: &mut Vec<u8>) {
    out.extend_from_slice(number.to_string().as_bytes());
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn stable_json_hash_sorts_object_keys_but_preserves_array_order() {
        assert_eq!(
            stable_json_hash(&json!({"b": 1, "a": [2, 1]})),
            stable_json_hash(&json!({"a": [2, 1], "b": 1}))
        );
        assert_ne!(
            stable_json_hash(&json!({"a": [1, 2], "b": 1})),
            stable_json_hash(&json!({"a": [2, 1], "b": 1}))
        );
    }
}
