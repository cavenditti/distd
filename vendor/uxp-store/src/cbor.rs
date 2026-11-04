//! The CBOR subset store nodes and messages use, in core deterministic encoding (RFC 8949
//! §4.2.1): unsigned integers, byte and text strings, arrays, maps with unsigned integer keys and
//! booleans, with definite lengths and the shortest heads.
//!
//! The decoder accepts nothing else, so bytes it accepts re-encode to themselves.

use alloc::vec::Vec;

use crate::{Digest, Error};

const UINT: u8 = 0;
const BYTES: u8 = 2;
const TEXT: u8 = 3;
const ARRAY: u8 = 4;
const MAP: u8 = 5;
const SIMPLE: u8 = 7;

fn head(buf: &mut Vec<u8>, major: u8, value: u64) {
    let major = major << 5;
    match value {
        0..=23 => buf.push(major | value as u8),
        24..=0xff => buf.extend_from_slice(&[major | 24, value as u8]),
        0x100..=0xffff => {
            buf.push(major | 25);
            buf.extend_from_slice(&(value as u16).to_be_bytes());
        }
        0x1_0000..=0xffff_ffff => {
            buf.push(major | 26);
            buf.extend_from_slice(&(value as u32).to_be_bytes());
        }
        _ => {
            buf.push(major | 27);
            buf.extend_from_slice(&value.to_be_bytes());
        }
    }
}

pub fn uint(buf: &mut Vec<u8>, value: u64) {
    head(buf, UINT, value);
}

pub fn bytes(buf: &mut Vec<u8>, value: &[u8]) {
    head(buf, BYTES, value.len() as u64);
    buf.extend_from_slice(value);
}

pub fn text(buf: &mut Vec<u8>, value: &str) {
    head(buf, TEXT, value.len() as u64);
    buf.extend_from_slice(value.as_bytes());
}

pub fn array(buf: &mut Vec<u8>, len: usize) {
    head(buf, ARRAY, len as u64);
}

/// A map header. Callers write keys in ascending order, which for unsigned integer keys is
/// the deterministic order.
pub fn map(buf: &mut Vec<u8>, len: usize) {
    head(buf, MAP, len as u64);
}

pub fn boolean(buf: &mut Vec<u8>, value: bool) {
    buf.push(if value { 0xf5 } else { 0xf4 });
}

/// A strict reader over one encoded item.
pub struct Decoder<'a> {
    input: &'a [u8],
    pos: usize,
}

impl<'a> Decoder<'a> {
    pub fn new(input: &'a [u8]) -> Self {
        Self { input, pos: 0 }
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], Error> {
        let end = self
            .pos
            .checked_add(len)
            .filter(|&end| end <= self.input.len())
            .ok_or(Error::Cbor)?;
        let out = &self.input[self.pos..end];
        self.pos = end;
        Ok(out)
    }

    /// Reads a head, rejecting indefinite lengths, reserved values and longer forms than needed.
    fn head(&mut self) -> Result<(u8, u64), Error> {
        let initial = self.take(1)?[0];
        let (major, info) = (initial >> 5, initial & 0x1f);
        let (value, min) = match info {
            0..=23 => return Ok((major, u64::from(info))),
            24 => (u64::from(self.take(1)?[0]), 24),
            25 => (
                u64::from(u16::from_be_bytes(self.take(2)?.try_into().unwrap())),
                0x100,
            ),
            26 => (
                u64::from(u32::from_be_bytes(self.take(4)?.try_into().unwrap())),
                0x1_0000,
            ),
            27 => (
                u64::from_be_bytes(self.take(8)?.try_into().unwrap()),
                0x1_0000_0000,
            ),
            _ => return Err(Error::Cbor),
        };
        if value < min || major == SIMPLE {
            return Err(Error::Cbor);
        }
        Ok((major, value))
    }

    fn expect(&mut self, major: u8) -> Result<u64, Error> {
        match self.head()? {
            (m, value) if m == major => Ok(value),
            _ => Err(Error::Shape),
        }
    }

    pub fn uint(&mut self) -> Result<u64, Error> {
        self.expect(UINT)
    }

    pub fn bytes(&mut self) -> Result<&'a [u8], Error> {
        let len = self.expect(BYTES)?;
        self.take(usize::try_from(len).map_err(|_| Error::Cbor)?)
    }

    pub fn digest(&mut self) -> Result<Digest, Error> {
        self.bytes()?.try_into().map_err(|_| Error::Shape)
    }

    pub fn text(&mut self) -> Result<&'a str, Error> {
        let len = self.expect(TEXT)?;
        let raw = self.take(usize::try_from(len).map_err(|_| Error::Cbor)?)?;
        core::str::from_utf8(raw).map_err(|_| Error::Cbor)
    }

    /// An array header; returns the number of items, bounded by the bytes left so that a hostile
    /// length cannot drive an allocation.
    pub fn array(&mut self) -> Result<usize, Error> {
        let len = self.expect(ARRAY)?;
        let len = usize::try_from(len).map_err(|_| Error::Cbor)?;
        if len > self.input.len() - self.pos {
            return Err(Error::Cbor);
        }
        Ok(len)
    }

    pub fn boolean(&mut self) -> Result<bool, Error> {
        match self.take(1)?[0] {
            0xf4 => Ok(false),
            0xf5 => Ok(true),
            _ => Err(Error::Shape),
        }
    }

    /// Fails unless the whole input has been read.
    pub fn finish(self) -> Result<(), Error> {
        if self.pos == self.input.len() {
            Ok(())
        } else {
            Err(Error::Cbor)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn heads_use_the_shortest_form() {
        for (value, len) in [
            (0u64, 1),
            (23, 1),
            (24, 2),
            (255, 2),
            (256, 3),
            (65_536, 5),
            (1 << 32, 9),
        ] {
            let mut buf = Vec::new();
            uint(&mut buf, value);
            assert_eq!(buf.len(), len, "{value}");
            assert_eq!(Decoder::new(&buf).uint(), Ok(value));
        }
    }

    #[test]
    fn longer_heads_are_rejected() {
        for bad in [
            &[0x18, 0x17][..],
            &[0x19, 0x00, 0xff],
            &[0x1a, 0, 0, 0xff, 0xff],
            &[0x1f],
            &[0x5f],
        ] {
            assert_eq!(Decoder::new(bad).uint(), Err(Error::Cbor), "{bad:02x?}");
        }
    }

    #[test]
    fn trailing_bytes_are_rejected() {
        let mut d = Decoder::new(&[0x01, 0x02]);
        assert_eq!(d.uint(), Ok(1));
        assert_eq!(d.finish(), Err(Error::Cbor));
    }

    #[test]
    fn huge_array_lengths_are_rejected_before_allocation() {
        assert_eq!(
            Decoder::new(&[0x9b, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]).array(),
            Err(Error::Cbor)
        );
    }
}
