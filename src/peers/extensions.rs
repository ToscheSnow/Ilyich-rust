use crate::file_parsing::{parser_decoder::BencodeDecoder, parser_types::BencodeVal};
use bytes::{Buf, BufMut, Bytes, BytesMut};

pub const METADATA: u8 = 1;
pub const PEX: u8 = 2;
pub const MAX_METADATA: usize = 16 * 1024 * 1024;

#[derive(Default)]
pub struct Extensions {
  pub metadata: Option<u8>,
  pub pex: Option<u8>,
  pub size: Option<usize>,
}

impl Extensions {
  pub fn update(&mut self, payload: &[u8], metadata: bool) -> Result<(), String> {
    let BencodeVal::Dict(dict) = BencodeDecoder::new(payload.to_vec()).parse()? else {
      return Err("Bad extension handshake".into());
    };
    if let Some(BencodeVal::Dict(map)) = dict.get("m") {
      for (name, id) in [
        ("ut_metadata", &mut self.metadata),
        ("ut_pex", &mut self.pex),
      ] {
        if let Some(value) = map.get(name) {
          *id = match value {
            BencodeVal::Int(n @ 1..=255) => Some(*n as u8),
            _ => None,
          };
        }
      }
    }
    if metadata && let Some(size) = dict.get("metadata_size") {
      let BencodeVal::Int(n) = size else {
        return Err("Invalid metadata size".into());
      };
      if !(1..=MAX_METADATA as i64).contains(n) || self.size.is_some_and(|old| old != *n as usize) {
        return Err("Invalid metadata size".into());
      }
      self.size = Some(*n as usize);
    }
    Ok(())
  }
}

pub fn frame(id: u8, payload: &[u8]) -> Bytes {
  let mut buf = BytesMut::with_capacity(payload.len() + 6);
  buf.put_u32((payload.len() + 2) as u32);
  buf.put_u8(20);
  buf.put_u8(id);
  buf.extend_from_slice(payload);
  buf.freeze()
}

pub fn handshake(metadata: bool) -> Bytes {
  if metadata {
    frame(0, b"d1:md11:ut_metadatai1eee")
  } else {
    frame(0, b"d1:md6:ut_pexi2eee")
  }
}

pub fn read_message(buf: &mut BytesMut) -> Result<Option<Bytes>, String> {
  if buf.len() < 4 {
    return Ok(None);
  }
  let len = u32::from_be_bytes(buf[..4].try_into().unwrap()) as usize;
  if len > 1024 * 1024 {
    return Err("Oversized peer frame".into());
  }
  if buf.len() < 4 + len {
    return Ok(None);
  }
  buf.advance(4);
  Ok(Some(buf.split_to(len).freeze()))
}

#[test]
fn extensions_and_frames() {
  let mut state = Extensions::default();
  let mut buf = BytesMut::from(&handshake(true)[..3]);
  assert!(read_message(&mut buf).unwrap().is_none());
  buf.extend_from_slice(&handshake(true)[3..]);
  buf.extend_from_slice(&[0; 4]);
  let msg = read_message(&mut buf).unwrap().unwrap();
  state.update(&msg[2..], true).unwrap();
  assert_eq!(state.metadata, Some(1));
  assert!(state.pex.is_none());
  assert!(read_message(&mut buf).unwrap().unwrap().is_empty());
  state.update(b"d1:md6:ut_pexi99eee", false).unwrap();
  assert_eq!((state.pex, state.metadata), (Some(99), Some(1)));
  state.update(b"d1:md6:ut_pexi0eee", false).unwrap();
  assert!(state.pex.is_none());
  assert!(state.update(b"d13:metadata_sizei16777217ee", true).is_err());
  assert!(read_message(&mut BytesMut::from(&[255; 4][..])).is_err());
}
