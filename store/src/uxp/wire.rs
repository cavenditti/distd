//! Strict deterministic CBOR and bounded STORE continuation framing.
use super::{Error, Result};
use std::collections::BTreeMap;
use uxp_store::cbor;

pub const MAX_LOGICAL: usize = 16 * 1024 * 1024;
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Uint(u64),
    Bytes(Vec<u8>),
    Array(Vec<Value>),
    Map(BTreeMap<u64, Value>),
    Bool(bool),
}
impl Value {
    pub fn uint(&self) -> Result<u64> {
        if let Self::Uint(v) = self {
            Ok(*v)
        } else {
            Err(Error::BadMessage)
        }
    }
    pub fn bytes(&self) -> Result<&[u8]> {
        if let Self::Bytes(v) = self {
            Ok(v)
        } else {
            Err(Error::BadMessage)
        }
    }
    pub fn digest(&self) -> Result<[u8; 32]> {
        self.bytes()?.try_into().map_err(|_| Error::BadMessage)
    }
    pub fn array(&self) -> Result<&[Value]> {
        if let Self::Array(v) = self {
            Ok(v)
        } else {
            Err(Error::BadMessage)
        }
    }
    pub fn map(&self) -> Result<&BTreeMap<u64, Value>> {
        if let Self::Map(v) = self {
            Ok(v)
        } else {
            Err(Error::BadMessage)
        }
    }
    pub fn boolean(&self) -> Result<bool> {
        if let Self::Bool(v) = self {
            Ok(*v)
        } else {
            Err(Error::BadMessage)
        }
    }
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.write(&mut out);
        out
    }
    fn write(&self, out: &mut Vec<u8>) {
        match self {
            Self::Uint(v) => cbor::uint(out, *v),
            Self::Bytes(v) => cbor::bytes(out, v),
            Self::Bool(v) => cbor::boolean(out, *v),
            Self::Array(v) => {
                cbor::array(out, v.len());
                for item in v {
                    item.write(out);
                }
            }
            Self::Map(v) => {
                cbor::map(out, v.len());
                for (key, value) in v {
                    cbor::uint(out, *key);
                    value.write(out);
                }
            }
        }
    }
}
pub fn map(fields: impl IntoIterator<Item = (u64, Value)>) -> Value {
    Value::Map(fields.into_iter().collect())
}
pub fn message(kind: u64, body: Value) -> Value {
    Value::Array(vec![Value::Uint(kind), body])
}
pub fn split(value: &Value) -> Result<(u64, &BTreeMap<u64, Value>)> {
    let items = value.array()?;
    if items.len() != 2 {
        return Err(Error::BadMessage);
    }
    Ok((items[0].uint()?, items[1].map()?))
}
pub fn field(map: &BTreeMap<u64, Value>, key: u64) -> Result<&Value> {
    map.get(&key).ok_or(Error::BadMessage)
}
pub fn fields(map: &BTreeMap<u64, Value>, allowed: &[u64]) -> Result<()> {
    if map.keys().any(|k| !allowed.contains(k)) {
        Err(Error::BadMessage)
    } else {
        Ok(())
    }
}

pub fn decode(bytes: &[u8]) -> Result<Value> {
    struct Parser<'a> {
        bytes: &'a [u8],
        at: usize,
        items: usize,
    }
    impl Parser<'_> {
        fn take(&mut self, n: usize) -> Result<&[u8]> {
            let end = self
                .at
                .checked_add(n)
                .filter(|&e| e <= self.bytes.len())
                .ok_or(Error::BadMessage)?;
            let out = &self.bytes[self.at..end];
            self.at = end;
            Ok(out)
        }
        fn value(&mut self, depth: usize) -> Result<Value> {
            self.items += 1;
            if depth > 16 || self.items > 1_000_000 {
                return Err(Error::TooLarge);
            }
            let b = self.take(1)?[0];
            if b == 0xf4 || b == 0xf5 {
                return Ok(Value::Bool(b == 0xf5));
            }
            let (major, add) = (b >> 5, b & 31);
            let (n, min) = match add {
                0..=23 => (u64::from(add), 0),
                24 => (u64::from(self.take(1)?[0]), 24),
                25 => (
                    u64::from(u16::from_be_bytes(self.take(2)?.try_into().unwrap())),
                    256,
                ),
                26 => (
                    u64::from(u32::from_be_bytes(self.take(4)?.try_into().unwrap())),
                    65536,
                ),
                27 => (
                    u64::from_be_bytes(self.take(8)?.try_into().unwrap()),
                    1 << 32,
                ),
                _ => return Err(Error::BadMessage),
            };
            if n < min {
                return Err(Error::BadMessage);
            }
            if major == 0 {
                return Ok(Value::Uint(n));
            }
            let n = usize::try_from(n).map_err(|_| Error::TooLarge)?;
            if n > self.bytes.len() - self.at {
                return Err(Error::BadMessage);
            }
            match major {
                2 => Ok(Value::Bytes(self.take(n)?.to_vec())),
                4 => {
                    let mut out = Vec::new();
                    for _ in 0..n {
                        out.push(self.value(depth + 1)?);
                    }
                    Ok(Value::Array(out))
                }
                5 => {
                    let mut out = BTreeMap::new();
                    let mut previous = None;
                    for _ in 0..n {
                        let key = self.value(depth + 1)?.uint()?;
                        if previous.is_some_and(|p| p >= key) {
                            return Err(Error::BadMessage);
                        }
                        previous = Some(key);
                        out.insert(key, self.value(depth + 1)?);
                    }
                    Ok(Value::Map(out))
                }
                _ => Err(Error::BadMessage),
            }
        }
    }
    if bytes.len() > MAX_LOGICAL {
        return Err(Error::TooLarge);
    }
    let mut parser = Parser {
        bytes,
        at: 0,
        items: 0,
    };
    let value = parser.value(0)?;
    if parser.at != bytes.len() {
        return Err(Error::BadMessage);
    }
    Ok(value)
}

#[derive(Default)]
pub struct Assembler {
    pending: Vec<u8>,
    total: Option<usize>,
}
impl Assembler {
    pub fn incomplete(&self) -> bool {
        self.total.is_some()
    }
    pub fn push(&mut self, frame: &[u8], mms: usize, response: bool) -> Result<Option<Value>> {
        if frame.len() > mms {
            return Err(Error::TooLarge);
        }
        let result = self.accept(frame, response);
        if result.is_err() {
            self.pending.clear();
            self.total = None;
        }
        result
    }
    fn accept(&mut self, frame: &[u8], response: bool) -> Result<Option<Value>> {
        let value = decode(frame)?;
        let (kind, body) = split(&value)?;
        if kind == 0xff && response {
            self.pending.clear();
            self.total = None;
            return Ok(Some(value));
        }
        let fragment = if response { 0xe3 } else { 0x63 };
        let allowed = if response {
            [0xe0, 0xe1, 0xe2]
        } else {
            [0x60, 0x61, 0x62]
        };
        if kind != fragment {
            if self.incomplete() || !allowed.contains(&kind) {
                return Err(Error::BadMessage);
            }
            return Ok(Some(value));
        }
        fields(body, &[1, 2, 3])?;
        let total = usize::try_from(field(body, 1)?.uint()?).map_err(|_| Error::TooLarge)?;
        let offset = usize::try_from(field(body, 2)?.uint()?).map_err(|_| Error::TooLarge)?;
        let data = field(body, 3)?.bytes()?;
        if total == 0
            || total > MAX_LOGICAL
            || data.is_empty()
            || offset != self.pending.len()
            || self.total.is_some_and(|t| t != total)
            || offset.checked_add(data.len()).is_none_or(|e| e > total)
        {
            return Err(Error::BadMessage);
        }
        self.total = Some(total);
        self.pending.extend_from_slice(data);
        if self.pending.len() != total {
            return Ok(None);
        }
        let assembled = decode(&self.pending)?;
        if !allowed.contains(&split(&assembled)?.0) {
            return Err(Error::BadMessage);
        }
        self.pending.clear();
        self.total = None;
        Ok(Some(assembled))
    }
}

pub fn fragment(value: &Value, mms: usize, response: bool) -> Result<Vec<Vec<u8>>> {
    let bytes = value.encode();
    if bytes.len() > MAX_LOGICAL {
        return Err(Error::TooLarge);
    }
    if bytes.len() <= mms {
        return Ok(vec![bytes]);
    }
    if mms < 64 {
        return Err(Error::TooLarge);
    }
    let mut out = Vec::new();
    for (i, chunk) in bytes.chunks(mms - 32).enumerate() {
        out.push(
            message(
                if response { 0xe3 } else { 0x63 },
                map([
                    (1, Value::Uint(bytes.len() as u64)),
                    (2, Value::Uint((i * (mms - 32)) as u64)),
                    (3, Value::Bytes(chunk.to_vec())),
                ]),
            )
            .encode(),
        );
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn strict_cbor_and_fragments() {
        for bad in [&[0x18, 1][..], &[0xa2, 1, 0, 1, 1], &[0x9f, 0xff], &[0, 0]] {
            assert!(decode(bad).is_err());
        }
        let value = message(0x60, map([(1, Value::Bytes(vec![7; 50_000]))]));
        let frames = fragment(&value, 16384, false).unwrap();
        let mut assembler = Assembler::default();
        for f in &frames[..frames.len() - 1] {
            assert!(assembler.push(f, 16384, false).unwrap().is_none());
        }
        assert_eq!(
            assembler
                .push(frames.last().unwrap(), 16384, false)
                .unwrap(),
            Some(value)
        );
        assert!(assembler.push(&frames[1], 16384, false).is_err());
        assert!(assembler.push(&frames[0], 16384, true).is_err());
    }
}
