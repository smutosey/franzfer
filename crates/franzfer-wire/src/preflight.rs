//! Scan only KFTP message frames. Raw chunks and byte strings remain opaque.
use crate::Error;
use prost::encoding::decode_varint;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Frame {
    Envelope,
    Manifest,
    Inline,
    Begin,
    Chunk,
    End,
    Claim,
    Receipt,
}

enum Kind {
    U32,
    U64,
    Bytes,
    Nested(Frame),
}

fn known(frame: Frame, field: u32) -> Option<Kind> {
    use Frame::*;
    use Kind::*;
    Some(match (frame, field) {
        (Envelope, 1 | 2) | (Begin, 2 | 3) | (Chunk, 1) | (End, 1) | (Receipt, 3 | 5) => U32,
        (Envelope, 4 | 9) | (Manifest, 2) | (Receipt, 2 | 6) => U64,
        (Envelope, 3 | 5..=8)
        | (Manifest, 1 | 3 | 4)
        | (Inline | Chunk | End, 2)
        | (Claim, 2..=4)
        | (Receipt, 1 | 4) => Bytes,
        (Envelope, 10) => Nested(Inline),
        (Envelope, 11) => Nested(Begin),
        (Envelope, 12) => Nested(Chunk),
        (Envelope, 13) => Nested(End),
        (Envelope, 14) => Nested(Claim),
        (Envelope, 15) => Nested(Receipt),
        (Inline | Begin | Claim, 1) => Nested(Manifest),
        _ => return None,
    })
}

fn number(data: &mut &[u8]) -> Result<u64, Error> {
    decode_varint(data).map_err(|_| Error::Wire)
}

fn scan(mut data: &[u8], frame: Frame) -> Result<(), Error> {
    let mut seen: u32 = 0;
    let mut body = false;
    while !data.is_empty() {
        let tag = u32::try_from(number(&mut data)?).map_err(|_| Error::Wire)?;
        let field = tag >> 3;
        let kind = known(frame, field);
        if field == 0 {
            return Err(Error::Wire);
        }
        if frame == Frame::Envelope && (10..=31).contains(&field) {
            if body || kind.is_none() {
                return Err(Error::Wire);
            }
            body = true;
        }
        if kind.is_some() {
            if seen & (1 << field) != 0 {
                return Err(Error::Wire);
            }
            seen |= 1 << field;
        }
        match (tag & 7, kind) {
            (0, Some(Kind::U32)) => {
                if number(&mut data)? > u64::from(u32::MAX) {
                    return Err(Error::Wire);
                }
            }
            (0, Some(Kind::U64) | None) => {
                number(&mut data)?;
            }
            (2, k @ (Some(Kind::Bytes | Kind::Nested(_)) | None)) => {
                let n = usize::try_from(number(&mut data)?).map_err(|_| Error::Wire)?;
                let (payload, rest) = data.split_at_checked(n).ok_or(Error::Wire)?;
                if let Some(Kind::Nested(child)) = k {
                    scan(payload, child)?;
                }
                data = rest;
            }
            (1, None) => data = data.get(8..).ok_or(Error::Wire)?,
            (5, None) => data = data.get(4..).ok_or(Error::Wire)?,
            _ => return Err(Error::Wire),
        }
    }
    if frame == Frame::Envelope && !body {
        return Err(Error::Wire);
    }
    Ok(())
}

pub fn check(data: &[u8]) -> Result<(), Error> {
    scan(data, Frame::Envelope)
}
