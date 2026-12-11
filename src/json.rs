//! A small, strict JSON parser used only for Avro schema JSON (≤ 1 MiB).
//!
//! We deliberately do not pull in a JSON dependency: the schema grammar is a
//! subset of JSON and keeping the parser in-tree gives full control over
//! recursion depth and error messages.

use std::fmt;

#[derive(Debug, Clone, PartialEq)]
pub enum Jv {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
    Arr(Vec<Jv>),
    Obj(Vec<(String, Jv)>),
}

impl Jv {
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Jv::Str(s) => Some(s),
            _ => None,
        }
    }
    pub fn as_array(&self) -> Option<&Vec<Jv>> {
        match self {
            Jv::Arr(a) => Some(a),
            _ => None,
        }
    }
    pub fn as_object(&self) -> Option<&Vec<(String, Jv)>> {
        match self {
            Jv::Obj(o) => Some(o),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct JsonError {
    pub offset: usize,
    pub message: String,
}

impl fmt::Display for JsonError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "JSON parse error at byte {}: {}", self.offset, self.message)
    }
}
impl std::error::Error for JsonError {}

pub struct Parser<'a> {
    b: &'a [u8],
    p: usize,
    depth: usize,
    max_depth: usize,
}

pub fn parse(bytes: &[u8], max_depth: usize) -> Result<Jv, JsonError> {
    let mut p = Parser { b: bytes, p: 0, depth: 0, max_depth };
    p.ws();
    let v = p.value()?;
    p.ws();
    if p.p != p.b.len() {
        return Err(p.err(format!("trailing data after JSON value")));
    }
    Ok(v)
}

impl<'a> Parser<'a> {
    fn err(&self, msg: impl Into<String>) -> JsonError {
        JsonError { offset: self.p.min(self.b.len()), message: msg.into() }
    }

    fn peek(&self) -> Option<u8> {
        self.b.get(self.p).copied()
    }

    fn ws(&mut self) {
        while let Some(c) = self.peek() {
            match c {
                b' ' | b'\t' | b'\n' | b'\r' => self.p += 1,
                _ => break,
            }
        }
    }

    fn value(&mut self) -> Result<Jv, JsonError> {
        if self.depth > self.max_depth {
            return Err(self.err(format!("nesting depth exceeds {}", self.max_depth)));
        }
        self.ws();
        let Some(c) = self.peek() else {
            return Err(self.err("unexpected end of JSON"));
        };
        match c {
            b'{' => self.object(),
            b'[' => self.array(),
            b'"' => Ok(Jv::Str(self.string()?)),
            b't' | b'f' => self.boolean(),
            b'n' => self.null(),
            b'-' | b'0'..=b'9' => self.number(),
            _ => Err(self.err(format!("unexpected byte 0x{:02x}", c))),
        }
    }

    fn object(&mut self) -> Result<Jv, JsonError> {
        self.depth += 1;
        self.p += 1; // '{'
        let mut out = Vec::new();
        self.ws();
        if self.peek() == Some(b'}') {
            self.p += 1;
            self.depth -= 1;
            return Ok(Jv::Obj(out));
        }
        loop {
            self.ws();
            if self.peek() != Some(b'"') {
                return Err(self.err("expected string key in object"));
            }
            let key = self.string()?;
            self.ws();
            if self.peek() != Some(b':') {
                return Err(self.err("expected ':' after object key"));
            }
            self.p += 1;
            let val = self.value()?;
            out.push((key, val));
            self.ws();
            match self.peek() {
                Some(b',') => {
                    self.p += 1;
                    continue;
                }
                Some(b'}') => {
                    self.p += 1;
                    break;
                }
                _ => return Err(self.err("expected ',' or '}' in object")),
            }
        }
        self.depth -= 1;
        Ok(Jv::Obj(out))
    }

    fn array(&mut self) -> Result<Jv, JsonError> {
        self.depth += 1;
        self.p += 1; // '['
        let mut out = Vec::new();
        self.ws();
        if self.peek() == Some(b']') {
            self.p += 1;
            self.depth -= 1;
            return Ok(Jv::Arr(out));
        }
        loop {
            out.push(self.value()?);
            self.ws();
            match self.peek() {
                Some(b',') => {
                    self.p += 1;
                    continue;
                }
                Some(b']') => {
                    self.p += 1;
                    break;
                }
                _ => return Err(self.err("expected ',' or ']' in array")),
            }
        }
        self.depth -= 1;
        Ok(Jv::Arr(out))
    }

    fn boolean(&mut self) -> Result<Jv, JsonError> {
        if self.b[self.p..].starts_with(b"true") {
            self.p += 4;
            Ok(Jv::Bool(true))
        } else if self.b[self.p..].starts_with(b"false") {
            self.p += 5;
            Ok(Jv::Bool(false))
        } else {
            Err(self.err("invalid literal"))
        }
    }

    fn null(&mut self) -> Result<Jv, JsonError> {
        if self.b[self.p..].starts_with(b"null") {
            self.p += 4;
            Ok(Jv::Null)
        } else {
            Err(self.err("invalid literal"))
        }
    }

    fn number(&mut self) -> Result<Jv, JsonError> {
        let start = self.p;
        if self.peek() == Some(b'-') {
            self.p += 1;
        }
        while let Some(c) = self.peek() {
            match c {
                b'0'..=b'9' => self.p += 1,
                _ => break,
            }
        }
        let mut is_float = false;
        if self.peek() == Some(b'.') {
            is_float = true;
            self.p += 1;
            while let Some(c) = self.peek() {
                if matches!(c, b'0'..=b'9') {
                    self.p += 1;
                } else {
                    break;
                }
            }
        }
        if matches!(self.peek(), Some(b'e') | Some(b'E')) {
            is_float = true;
            self.p += 1;
            if matches!(self.peek(), Some(b'+') | Some(b'-')) {
                self.p += 1;
            }
            while let Some(c) = self.peek() {
                if matches!(c, b'0'..=b'9') {
                    self.p += 1;
                } else {
                    break;
                }
            }
        }
        let text = std::str::from_utf8(&self.b[start..self.p])
            .map_err(|_| self.err("invalid UTF-8 in number"))?;
        if is_float {
            text.parse::<f64>()
                .map(Jv::Float)
                .map_err(|_| self.err("invalid number"))
        } else {
            text.parse::<i64>()
                .map(Jv::Int)
                .or_else(|_| text.parse::<f64>().map(Jv::Float))
                .map_err(|_| self.err("invalid number"))
        }
    }

    fn string(&mut self) -> Result<String, JsonError> {
        // Assumes current byte is '"'.
        self.p += 1;
        let mut out = String::new();
        loop {
            let Some(c) = self.peek() else {
                return Err(self.err("unterminated string"));
            };
            match c {
                b'"' => {
                    self.p += 1;
                    return Ok(out);
                }
                b'\\' => {
                    self.p += 1;
                    let Some(e) = self.peek() else {
                        return Err(self.err("unterminated escape"));
                    };
                    self.p += 1;
                    match e {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'/' => out.push('/'),
                        b'b' => out.push('\u{0008}'),
                        b'f' => out.push('\u{000C}'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'u' => {
                            let cp = self.hex4()?;
                            if (0xD800..=0xDBFF).contains(&cp) {
                                // High surrogate; require a following \uXXXX low.
                                if self.b[self.p..].starts_with(b"\\u") {
                                    self.p += 2;
                                    let lo = self.hex4()?;
                                    if !(0xDC00..=0xDFFF).contains(&lo) {
                                        return Err(self.err("invalid low surrogate"));
                                    }
                                    let ch = 0x10000
                                        + ((cp - 0xD800) << 10)
                                        + (lo - 0xDC00);
                                    out.push(char::from_u32(ch).ok_or_else(|| {
                                        self.err("invalid surrogate pair")
                                    })?);
                                } else {
                                    return Err(self.err("unpaired high surrogate"));
                                }
                            } else if (0xDC00..=0xDFFF).contains(&cp) {
                                return Err(self.err("unpaired low surrogate"));
                            } else {
                                out.push(
                                    char::from_u32(cp)
                                        .ok_or_else(|| self.err("invalid unicode escape"))?,
                                );
                            }
                        }
                        _ => return Err(self.err(format!("invalid escape \\{}", e as char))),
                    }
                }
                0x00..=0x1F => return Err(self.err("unescaped control character in string")),
                _ => {
                    // Copy a maximal run of valid UTF-8 bytes through.
                    let start = self.p;
                    while let Some(d) = self.peek() {
                        if d == b'"' || d == b'\\' || d < 0x20 {
                            break;
                        }
                        self.p += 1;
                    }
                    let slice = &self.b[start..self.p];
                    let s = std::str::from_utf8(slice)
                        .map_err(|_| self.err("invalid UTF-8 in JSON string"))?;
                    out.push_str(s);
                }
            }
        }
    }

    fn hex4(&mut self) -> Result<u32, JsonError> {
        if self.p + 4 > self.b.len() {
            return Err(self.err("truncated \\u escape"));
        }
        let mut v = 0u32;
        for _ in 0..4 {
            let c = self.b[self.p];
            self.p += 1;
            let d = match c {
                b'0'..=b'9' => (c - b'0') as u32,
                b'a'..=b'f' => (c - b'a' + 10) as u32,
                b'A'..=b'F' => (c - b'A' + 10) as u32,
                _ => return Err(self.err("invalid hex digit in \\u escape")),
            };
            v = (v << 4) | d;
        }
        Ok(v)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_schema_shapes() {
        let v = parse(
            br#"{"type":"record","name":"R","namespace":"n","fields":[{"name":"a","type":["null","string"]}]}"#,
            64,
        )
        .unwrap();
        let get = |key: &str| match &v {
            Jv::Obj(o) => o.iter().find(|(k, _)| k == key).map(|(_, x)| x),
            _ => None,
        };
        assert_eq!(get("name").and_then(Jv::as_str), Some("R"));
        let f = get("fields").unwrap().as_array().unwrap().get(0).unwrap();
        let ftype = match f {
            Jv::Obj(o) => o.iter().find(|(k, _)| k == "type").map(|(_, x)| x),
            _ => None,
        };
        assert!(ftype.unwrap().as_array().is_some());
    }

    #[test]
    fn escapes_and_surrogates() {
        let v = parse(r#""a\né😀""#.as_bytes(), 8).unwrap();
        assert_eq!(v, Jv::Str("a\n\u{e9}😀".to_string()));
        // Surrogate pair escape for U+1F600.
        let v2 = parse(b"\"\\uD83D\\uDE00\"", 8).unwrap();
        assert_eq!(v2, Jv::Str("😀".to_string()));
    }

    #[test]
    fn rejects_trailing_and_bad() {
        assert!(parse(b"{}x", 8).is_err());
        assert!(parse(b"{\"a\":}", 8).is_err());
        assert!(parse(b"\"\xff\"", 8).is_err());
    }
}
