use crate::peers::client::BLOCK_SIZE;
use bytes::Bytes;

pub struct Assembly {
  data: Vec<u8>,
  received: Vec<u64>,
  remaining: usize,
}

impl Assembly {
  pub fn new(length: usize) -> Self {
    let blocks = length.div_ceil(BLOCK_SIZE as usize);
    Self {
      data: Vec::with_capacity(length),
      received: vec![0; blocks.div_ceil(64)],
      remaining: blocks,
    }
  }

  // PieceManager checks the offset and exact block length before we get here.
  pub fn insert(&mut self, offset: usize, block: &[u8]) -> bool {
    let idx = offset / BLOCK_SIZE as usize;
    let mask = 1u64 << (idx % 64);
    let word = &mut self.received[idx / 64];
    if *word & mask != 0 {
      return false;
    }
    *word |= mask;
    if offset >= self.data.len() {
      self.data.resize(offset, 0);
      self.data.extend_from_slice(block);
    } else {
      self.data[offset..offset + block.len()].copy_from_slice(block);
    }
    self.remaining -= 1;
    self.remaining == 0
  }

  pub fn finish(self) -> Bytes {
    debug_assert_eq!(self.remaining, 0);
    self.data.into()
  }
}

#[test]
fn out_of_order_assembly() {
  let size = BLOCK_SIZE as usize;
  let mut piece = Assembly::new(65 * size + 3);
  assert!(!piece.insert(65 * size, b"end"));
  assert!(!piece.insert(65 * size, b"bad"));
  for i in 0..65 {
    assert_eq!(piece.insert(i * size, &vec![i as u8; size]), i == 64);
  }
  let bytes = piece.finish();
  assert_eq!(&bytes[65 * size..], b"end");
  for i in 0..65 {
    assert_eq!(bytes[i * size], i as u8);
  }
}
