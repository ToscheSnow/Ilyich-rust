use super::bitfield::{add_piece, has_piece};
use crate::peers::peer::PeerHandle;
use std::collections::HashMap;

pub struct Availability {
  pub counts: Vec<u32>,
  peers: HashMap<PeerHandle, Vec<u8>>,
}

impl Availability {
  pub fn new(total: u32) -> Self {
    Self {
      counts: vec![0; total as usize],
      peers: HashMap::new(),
    }
  }

  pub fn replace(&mut self, peer: &PeerHandle, bits: &[u8]) {
    let previous = self.peers.entry(peer.clone()).or_default();
    for i in 0..previous.len().max(bits.len()) {
      let old = previous.get(i).copied().unwrap_or(0);
      let new = bits.get(i).copied().unwrap_or(0);
      let mut changes = old ^ new;
      while changes != 0 {
        let bit = changes.leading_zeros() as usize;
        let mask = 0x80 >> bit;
        changes &= !mask;
        if let Some(count) = self.counts.get_mut(i * 8 + bit) {
          if new & mask == 0 {
            *count = count.saturating_sub(1);
          } else {
            *count += 1;
          }
        }
      }
    }
    previous.clear();
    previous.extend_from_slice(bits);
  }

  pub fn have(&mut self, peer: &PeerHandle, index: u32) {
    let idx = index as usize;
    if idx >= self.counts.len() {
      return;
    }
    let bits = self.peers.entry(peer.clone()).or_default();
    if !has_piece(bits, idx) {
      bits.resize(self.counts.len().div_ceil(8), 0);
      add_piece(bits, idx);
      self.counts[idx] += 1;
    }
  }

  pub fn remove(&mut self, peer: &PeerHandle) {
    if let Some(bits) = self.peers.remove(peer) {
      for (idx, count) in self.counts.iter_mut().enumerate() {
        if has_piece(&bits, idx) {
          *count = count.saturating_sub(1)
        }
      }
    }
  }
}
