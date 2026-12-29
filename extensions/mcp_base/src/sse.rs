use serde_json::Value;

#[derive(Default)]
pub struct SseJsonRpcScanner {
    buffer: String,
    raw_bytes: Vec<u8>,
}

impl SseJsonRpcScanner {
    pub fn push_bytes(&mut self, chunk: &[u8]) {
        self.raw_bytes.extend_from_slice(chunk);
        let valid_up_to = match std::str::from_utf8(&self.raw_bytes) {
            Ok(valid) => {
                push_normalized_into(&mut self.buffer, valid);
                self.raw_bytes.clear();
                return;
            }
            Err(err) => err.valid_up_to(),
        };
        if valid_up_to > 0 {
            let valid =
                std::str::from_utf8(&self.raw_bytes[..valid_up_to]).expect("valid UTF-8 prefix");
            push_normalized_into(&mut self.buffer, valid);
            self.raw_bytes.drain(..valid_up_to);
        }
    }

    pub fn next_matching_response(&mut self, expected_id: &Value) -> Result<Option<Value>, String> {
        while let Some(idx) = self.buffer.find("\n\n") {
            let block = self.buffer[..idx].to_string();
            self.buffer.drain(..idx + 2);
            if let Some(found) = parse_sse_block(&block, expected_id)? {
                return Ok(Some(found));
            }
        }
        Ok(None)
    }

    pub fn finish_remaining(&mut self, expected_id: &Value) -> Result<Option<Value>, String> {
        if !self.raw_bytes.is_empty() {
            let lossy = String::from_utf8_lossy(&self.raw_bytes).into_owned();
            self.raw_bytes.clear();
            push_normalized_into(&mut self.buffer, &lossy);
        }
        if let Some(found) = self.next_matching_response(expected_id)? {
            return Ok(Some(found));
        }
        let tail = std::mem::take(&mut self.buffer);
        if tail.trim().is_empty() {
            return Ok(None);
        }
        parse_sse_block(&tail, expected_id)
    }
}

fn push_normalized_into(buffer: &mut String, text: &str) {
    if !text.contains('\r') {
        buffer.push_str(text);
        return;
    }
    for ch in text.chars() {
        if ch != '\r' {
            buffer.push(ch);
        }
    }
}

fn parse_sse_block(block: &str, expected_id: &Value) -> Result<Option<Value>, String> {
    let mut data_lines = Vec::new();
    for line in block.lines() {
        if line.is_empty() || line.starts_with(':') {
            continue;
        }
        if let Some(rest) = line.strip_prefix("data:") {
            let trimmed = rest.strip_prefix(' ').unwrap_or(rest);
            data_lines.push(trimmed);
        }
    }
    if data_lines.is_empty() {
        return Ok(None);
    }
    let payload = data_lines.join("\n");
    let trimmed = payload.trim();
    if trimmed.is_empty() || trimmed == "[DONE]" {
        return Ok(None);
    }
    let parsed: Value = serde_json::from_str(trimmed)
        .map_err(|e| format!("invalid JSON-RPC payload in SSE event: {e}"))?;
    Ok(find_matching_jsonrpc_message(parsed, expected_id))
}

pub fn find_matching_jsonrpc_message(payload: Value, expected_id: &Value) -> Option<Value> {
    match payload {
        Value::Array(items) => items
            .into_iter()
            .find(|item| item.get("id") == Some(expected_id)),
        obj @ Value::Object(_) => {
            if obj.get("id") == Some(expected_id) {
                Some(obj)
            } else {
                None
            }
        }
        _ => None,
    }
}
