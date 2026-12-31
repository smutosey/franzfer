//! Same version-one wire format as the original Valkey journal.
//! Numeric counters remain unsigned big-endian blobs, including u64::MAX.
use super::*;

pub(crate) type Row = Vec<V>;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum V {
    Null,
    Int(i64),
    Text(String),
    Blob(Vec<u8>),
}

impl From<&str> for V {
    fn from(s: &str) -> Self {
        Self::Text(s.to_owned())
    }
}
impl From<&String> for V {
    fn from(s: &String) -> Self {
        Self::Text(s.clone())
    }
}
impl From<String> for V {
    fn from(s: String) -> Self {
        Self::Text(s)
    }
}
impl From<i64> for V {
    fn from(n: i64) -> Self {
        Self::Int(n)
    }
}
impl From<i32> for V {
    fn from(n: i32) -> Self {
        Self::Int(n.into())
    }
}
impl From<u64> for V {
    fn from(n: u64) -> Self {
        n.to_be_bytes().into()
    }
}
impl From<Vec<u8>> for V {
    fn from(b: Vec<u8>) -> Self {
        Self::Blob(b)
    }
}
impl<const N: usize> From<[u8; N]> for V {
    fn from(b: [u8; N]) -> Self {
        Self::Blob(b.into())
    }
}

impl V {
    pub(crate) fn text(&self) -> Result<&str> {
        if let Self::Text(s) = self {
            Ok(s)
        } else {
            Err(BAD)
        }
    }
    pub(crate) fn int(&self) -> Result<i64> {
        if let Self::Int(n) = self {
            Ok(*n)
        } else {
            Err(BAD)
        }
    }
    pub(crate) fn bytes(&self) -> Result<&[u8]> {
        if let Self::Blob(b) = self {
            Ok(b)
        } else {
            Err(BAD)
        }
    }
    pub(crate) fn fixed<const N: usize>(&self) -> Result<[u8; N]> {
        self.bytes()?.try_into().map_err(|_| BAD)
    }
    pub(crate) fn num(&self) -> Result<u64> {
        Ok(u64::from_be_bytes(self.fixed()?))
    }
}

pub(super) fn encode(row: &Row) -> Vec<u8> {
    let mut buf = Vec::new();
    for v in row {
        match v {
            V::Null => buf.push(0),
            V::Int(n) => {
                buf.push(1);
                buf.extend(n.to_be_bytes());
            }
            V::Text(_) | V::Blob(_) => {
                let (tag, bytes) = match v {
                    V::Text(s) => (2, s.as_bytes()),
                    V::Blob(b) => (3, b.as_slice()),
                    _ => unreachable!(),
                };
                buf.push(tag);
                buf.extend((bytes.len() as u64).to_be_bytes());
                buf.extend(bytes);
            }
        }
    }
    buf
}

// Lowercase columns are nullable. D=16-byte identifier, H=SHA-256, U=u64.
const SCHEMA: [&[u8]; 15] = [
    b"IT",
    b"TUH",
    b"DTUTTThuT",
    b"DDTBI",
    b"DTttT",
    b"DITU",
    b"TDUIBTB",
    b"ITTDTDUTUHtTTtU",
    b"TTTIBIII",
    b"DiDTUUI",
    b"DBUB",
    b"IBTU",
    b"IBTTTU",
    b"DDTI",
    b"DDDTIUUUII",
];

pub(super) fn validate(table: usize, id: i64, row: &Row) -> Result<()> {
    let schema = SCHEMA.get(table).ok_or(BAD)?;
    if id <= 0 || row.len() != schema.len() {
        return Err(BAD);
    }
    for (&kind, val) in schema.iter().zip(row) {
        if kind.is_ascii_lowercase() && val == &V::Null {
            continue;
        }
        match kind.to_ascii_uppercase() {
            b'I' => {
                val.int()?;
            }
            b'T' => {
                val.text()?;
            }
            b'B' => {
                val.bytes()?;
            }
            b'D' => {
                val.fixed::<16>()?;
            }
            b'H' => {
                val.fixed::<32>()?;
            }
            b'U' => {
                val.num()?;
            }
            _ => return Err(BAD),
        }
    }
    if matches!(table, STORAGE | INBOX | INCIDENTS | AUDIT) && row[0].int()? != id {
        return Err(BAD);
    }
    if table == STORAGE && id != 1 {
        return Err(BAD);
    }
    if table == POSITIONS
        && (row[3].int()? < 0
            || row[6].int()? < 0
            || row[6] > row[5]
            || !matches!(row[7].int()?, 0 | 1)
            || row[4].bytes()?.len() != 8)
    {
        return Err(BAD);
    }
    Ok(())
}

pub(crate) fn decode(mut data: &[u8]) -> Result<Row> {
    let mut values = Vec::new();
    while let Some(&tag) = data.split_off_first() {
        if values.len() >= 32 {
            return Err(BAD);
        }
        values.push(match tag {
            0 => V::Null,
            1 => V::Int(i64::from_be_bytes(
                data.split_off(..8)
                    .ok_or(BAD)?
                    .try_into()
                    .map_err(|_| BAD)?,
            )),
            2 | 3 => {
                let n = u64::from_be_bytes(
                    data.split_off(..8)
                        .ok_or(BAD)?
                        .try_into()
                        .map_err(|_| BAD)?,
                );
                let bytes = data
                    .split_off(..usize::try_from(n).map_err(|_| BAD)?)
                    .ok_or(BAD)?;
                if tag == 2 {
                    V::Text(std::str::from_utf8(bytes).map_err(|_| BAD)?.into())
                } else {
                    V::Blob(bytes.to_vec())
                }
            }
            _ => return Err(BAD),
        });
    }
    Ok(values)
}
