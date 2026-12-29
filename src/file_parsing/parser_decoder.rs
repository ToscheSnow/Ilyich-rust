use crate::file_parsing::parser_types::{BencodeDict, BencodeVal};
use bytes::Bytes;

pub enum ASCII {
  ZERO = 0x30,
  NINE = 0x39,
  COLON = 0x3a,
  L = 0x6c, // maps to lowercase 'l'
  E = 0x65, // maps to lowercase 'e'
  D = 0x64, // maps to lowercase 'd'
  I = 0x69, // maps to lowercase 'i'
  HP = 0x2d,
}

pub struct BencodeDecoder {
  buf: Bytes,
  pos: usize,
  depth: usize,
  nodes: usize,
  pub info_range: Option<std::ops::Range<usize>>,
}

impl BencodeDecoder {
  pub fn new(buf: impl Into<Bytes>) -> Self {
    Self {
      buf: buf.into(),
      pos: 0,
      depth: 0,
      nodes: 0,
      info_range: None,
    }
  }

  // check if any remaining bytes
  fn done(&self) -> bool {
    self.pos >= self.buf.len()
  }

  fn peek(&self) -> Result<u8, String> {
    if self.done() {
      return Err("unexpected EOF".into());
    }
    Ok(self.buf[self.pos])
  }

  fn next(&mut self) -> Result<u8, String> {
    let b = self.peek()?;
    self.pos += 1;
    Ok(b)
  }

  fn take(&mut self, n: usize) -> Result<Bytes, String> {
    let end = self.pos.checked_add(n).ok_or("unexpected EOF")?;
    if end > self.buf.len() {
      return Err("unexpected EOF".into());
    }

    // Mirrors TS `subarray` but creates an efficient referenced `Bytes` slice
    let bytes = self.buf.slice(self.pos..end);
    self.pos = end;

    Ok(bytes)
  }

  // check required bytes at a location throws Error otherwise
  fn expect(&mut self, byte: u8) -> Result<(), String> {
    if self.next()? != byte {
      return Err(format!("expected {:x}", byte));
    }
    Ok(())
  }

  // consume if what you needed else skip
  fn match_byte(&mut self, byte: u8) -> bool {
    if !self.done() && self.buf[self.pos] == byte {
      self.pos += 1;
      return true;
    }
    false
  }

  fn is_digit(byte: u8) -> bool {
    byte <= ASCII::NINE as u8 && byte >= ASCII::ZERO as u8
  }

  // integer i<base10>e
  fn parse_integer(&mut self) -> Result<i64, String> {
    let mut num: i64 = 0;
    let mut sign: i64 = 1;

    if self.done() || self.peek()? != ASCII::I as u8 {
      return Err("Expected integer".into());
    }

    self.next()?;

    // handle negative sign
    if self.match_byte(ASCII::HP as u8) {
      if self.peek()? == ASCII::ZERO as u8 || !Self::is_digit(self.peek()?) {
        return Err("Invalid integer".into());
      }
      sign = -1;
    }

    // handle leading 0s
    if self.match_byte(ASCII::ZERO as u8) {
      self.expect(ASCII::E as u8)?;
      return Ok(0);
    }

    // get number in base 10
    if !Self::is_digit(self.peek()?) {
      return Err("Empty integer".into());
    }
    while !self.done() && Self::is_digit(self.peek()?) {
      let next_byte = self.next()?;
      num = num
        .checked_mul(10)
        .and_then(|n| n.checked_add((next_byte - ASCII::ZERO as u8) as i64))
        .ok_or("Integer overflow")?;
    }

    // integer termination symbol e
    self.expect(ASCII::E as u8)?;

    num
      .checked_mul(sign)
      .ok_or_else(|| "Integer overflow".into())
  }

  // byte Strings lengthInBytes:bytes
  fn parse_byte_string(&mut self) -> Result<Bytes, String> {
    if !Self::is_digit(self.peek()?) {
      return Err("Invalid call to byte string parser".into());
    }

    let mut len: usize = 0;

    // count bytes to be consumed
    while !self.done() && Self::is_digit(self.peek()?) {
      let next_byte = self.next()?;
      len = len
        .checked_mul(10)
        .and_then(|n| n.checked_add((next_byte - ASCII::ZERO as u8) as usize))
        .ok_or("Invalid byte string length")?;
    }

    self.expect(ASCII::COLON as u8)?;

    // consume len bytes from the buffer
    self.take(len)
  }

  fn parse_list(&mut self) -> Result<Vec<BencodeVal>, String> {
    if self.done() || self.peek()? != ASCII::L as u8 {
      return Err("invalid call to list parser".into());
    }

    self.next()?;

    let mut res_list: Vec<BencodeVal> = Vec::new();

    // parse items recursively
    while !self.done() && self.peek()? != ASCII::E as u8 {
      let item = self.parse_value()?;
      res_list.push(item);
    }

    self.expect(ASCII::E as u8)?;
    Ok(res_list)
  }

  // dict d<pairs>e
  fn parse_dict(&mut self) -> Result<BencodeDict, String> {
    // function to ensure sorted keys in actual byte order irrespective of text encoding
    fn compare_bytes(a: &[u8], b: &[u8]) -> std::cmp::Ordering {
      a.cmp(b)
    }

    if self.done() || self.peek()? != ASCII::D as u8 {
      return Err("Invalid call to dict parser".into());
    }

    let mut last_key_bytes: Option<Bytes> = None;

    // consume byte representing d
    self.next()?;

    let mut res = BencodeDict::new();

    while !self.done() && self.peek()? != ASCII::E as u8 {
      // check sorted
      let key_bytes = self.parse_byte_string()?;
      if let Some(last) = &last_key_bytes {
        if compare_bytes(last, &key_bytes) != std::cmp::Ordering::Less {
          return Err("Unsorted key in dict".into());
        }
      }

      // Translates TS: this.decoder.decode(keyBytes)
      let key =
        String::from_utf8(key_bytes.to_vec()).map_err(|_| "Invalid UTF-8 dictionary key")?;
      last_key_bytes = Some(key_bytes);

      let start = self.pos;
      let val = self.parse_value()?;
      if self.depth == 1 && key == "info" {
        self.info_range = Some(start..self.pos);
      }
      res.insert(key, val);
    }

    self.expect(ASCII::E as u8)?;
    Ok(res)
  }

  // choose functions to execute recursively for nested structures
  fn parse_value(&mut self) -> Result<BencodeVal, String> {
    self.nodes += 1;
    if self.depth >= 32 || self.nodes > 500_000 {
      return Err("Bencode limit exceeded".into());
    }
    self.depth += 1;
    let value = self.parse_inner();
    self.depth -= 1;
    value
  }

  fn parse_inner(&mut self) -> Result<BencodeVal, String> {
    if self.done() {
      return Err("unexpected EOF".into());
    }
    let c = self.peek()?;

    if c == ASCII::I as u8 {
      return Ok(BencodeVal::Int(self.parse_integer()?));
    }
    if c == ASCII::L as u8 {
      return Ok(BencodeVal::List(self.parse_list()?));
    }
    if c == ASCII::D as u8 {
      return Ok(BencodeVal::Dict(self.parse_dict()?));
    }
    if Self::is_digit(c) {
      return Ok(BencodeVal::Bytes(self.parse_byte_string()?));
    }

    Err(format!("Unexpected byte: 0x{:x} at pos {}", c, self.pos))
  }

  // general parsing function for torrent files
  pub fn parse_prefix(&mut self) -> Result<(BencodeVal, usize), String> {
    let value = self.parse_value()?;
    Ok((value, self.pos))
  }

  pub fn parse(&mut self) -> Result<BencodeVal, String> {
    let val = self.parse_value()?;
    if !self.done() {
      return Err(format!("Trailing data at pos {}", self.pos));
    }
    return Ok(val);
  }
}
