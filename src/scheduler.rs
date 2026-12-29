use std::{
  collections::{BTreeMap, HashMap, HashSet},
  time::{Duration, Instant},
};

use tokio::{
  select,
  sync::mpsc::{UnboundedReceiver, error::TrySendError},
  task::JoinHandle,
  time::interval,
};

use crate::{
  event::event::TorrentEvent,
  peers::{
    client::BLOCK_SIZE,
    peer::{
      PeerCommand::{self},
      PeerHandle,
    },
  },
  pieces::{
    bitfield::{add_piece, has_piece},
    piece_geometry::PieceGeometry,
  },
  storage_manager::BlockMeta,
};

const MIN_DEPTH: usize = 10;
const MAX_DEPTH: usize = 1000;
const TARGET_QUEUE_SECS: f64 = 3.0; // keep ~4s of data queued per peer
const REQUEST_TIMEOUT: Duration = Duration::from_secs(7);
const MEMORY_BUDGET: u64 = 64 * 1024 * 1024;

#[derive(Default)]
struct RateInfo {
  blocks: u32,
  per_sec: f64,
}

pub struct Scheduler {
  max_active_pieces: u16,
  pieces_in_slot: HashSet<u32>, // pieces we are currently downloading
  pending: BTreeMap<u32, Vec<u32>>, // piece -> offsets still to hand out (lowest piece first)

  active_peers: HashSet<PeerHandle>, // shared with PeerManager
  unchoked: HashSet<PeerHandle>,
  checked: Vec<u8>,
  verified_pieces: Vec<u8>,
  availability: crate::pieces::availability::Availability,
  cursor: u32,

  requested: HashMap<(u32, u32), (PeerHandle, Instant)>, // (piece, offset) -> who, when
  sweep_peers: Vec<PeerHandle>,
  per_peer: HashMap<PeerHandle, usize>, // in-flight count per peer
  peer_rate: HashMap<PeerHandle, RateInfo>,
  last_sweep: Instant,

  cooldown: HashMap<u32, Instant>,
  fail_count: HashMap<u32, u32>,

  event_queue: UnboundedReceiver<TorrentEvent>,
  total_pieces: u32,
  geometry: PieceGeometry,
}

impl Scheduler {
  pub fn new(
    event_queue: UnboundedReceiver<TorrentEvent>,
    total_length: u64,
    piece_length: u32,
  ) -> Self {
    let by_memory = (MEMORY_BUDGET / piece_length.max(1) as u64).clamp(1, 4096) as u16;
    let num_pieces = total_length.div_ceil(piece_length as u64);

    Self {
      max_active_pieces: by_memory,
      pieces_in_slot: HashSet::new(),
      pending: BTreeMap::new(),
      active_peers: HashSet::new(),
      unchoked: HashSet::new(),
      checked: vec![0; num_pieces.div_ceil(8) as usize],
      verified_pieces: vec![0_u8; ((num_pieces + 7) >> 3) as usize],
      availability: crate::pieces::availability::Availability::new(num_pieces as u32),
      cursor: 0,
      requested: HashMap::new(),
      sweep_peers: Vec::new(),
      per_peer: HashMap::new(),
      peer_rate: HashMap::new(),
      last_sweep: Instant::now(),
      cooldown: HashMap::new(),
      fail_count: HashMap::new(),
      event_queue,
      total_pieces: total_length.div_ceil(piece_length as u64) as u32,
      geometry: PieceGeometry::new(total_length, piece_length),
    }
  }

  pub fn run(mut self) -> JoinHandle<()> {
    tokio::spawn(async move {
      let mut sweep = interval(Duration::from_millis(200));
      loop {
        select! {
          event = self.event_queue.recv() => match event {
            Some(TorrentEvent::DownloadComplete) | None => break,
            Some(event) => self.reducer(event), // refills only the peer it concerns
          },
          _ = sweep.tick() => {
            self.update_rates();
            self.release_stale();
            self.schedule();
          },
        }
      }
    })
  }

  //mutates state
  fn reducer(&mut self, event: TorrentEvent) {
    match event {
      TorrentEvent::Unchoke(peer) if self.active_peers.contains(&peer) => {
        self.unchoked.insert(peer.clone());
        self.request_peer(&peer);
      }
      TorrentEvent::Choke(peer) => {
        self.unchoked.remove(&peer);
        self.release_requests_of(&peer);
      }
      TorrentEvent::Disconnect(peer) | TorrentEvent::Ban(peer) => {
        self.availability.remove(&peer);
        self.active_peers.remove(&peer);
        self.unchoked.remove(&peer);
        self.peer_rate.remove(&peer);
        self.release_requests_of(&peer);
      }
      TorrentEvent::BlockReceive(piece) => {
        if !self.pieces_in_slot.contains(&piece.piece_idx) {
          return; // late block for a piece we're no longer working on
        }
        let key = (piece.piece_idx, piece.offset);
        if let Some((peer, _)) = self.requested.remove(&key) {
          self.dec_inflight(&peer);
          self.peer_rate.entry(peer.clone()).or_default().blocks += 1;
          self.request_peer(&peer); // top this peer up right away ⚡
        } else if let Some(offs) = self.pending.get_mut(&piece.piece_idx) {
          // Only late responses can still have a requeued offset.
          offs.retain(|o| *o != piece.offset);
        }
      }
      TorrentEvent::PieceComplete(piece_idx, _len) => {
        add_piece(&mut self.verified_pieces, piece_idx as usize);
        self.forget_piece(piece_idx);
        self.fail_count.remove(&piece_idx);
        self.cooldown.remove(&piece_idx);
      }
      TorrentEvent::PieceFail(piece_idx) => {
        // free the slot and back off before retrying 🔁
        self.forget_piece(piece_idx);
        let n = self.fail_count.entry(piece_idx).or_insert(0);
        *n += 1;
        let secs = 2u64.pow((*n).min(6)).min(60);
        self
          .cooldown
          .insert(piece_idx, Instant::now() + Duration::from_secs(secs));
      }
      TorrentEvent::Missing(idx) => add_piece(&mut self.checked, idx as usize),
      TorrentEvent::Exists(idx, _len) => {
        add_piece(&mut self.verified_pieces, idx as usize);
        self.forget_piece(idx);
      }
      TorrentEvent::Bitfield(peer) if self.active_peers.contains(&peer) => {
        self
          .availability
          .replace(&peer, &peer.available_pieces.read().unwrap());
        self.request_peer(&peer);
      }
      TorrentEvent::Have(peer, idx) if self.active_peers.contains(&peer) => {
        self.availability.have(&peer, idx);
        self.request_peer(&peer);
      }
      TorrentEvent::Connect(peer) => {
        self.active_peers.insert(peer);
      }
      _ => {}
    }
  }

  fn dec_inflight(&mut self, peer: &PeerHandle) {
    if let Some(n) = self.per_peer.get_mut(peer) {
      *n = n.saturating_sub(1);
    }
  }

  /// piece finished or failed: forget every trace of it
  fn forget_piece(&mut self, piece_idx: u32) {
    if !self.pieces_in_slot.remove(&piece_idx) {
      return;
    }
    self.pending.remove(&piece_idx);
    for block in 0..self.geometry.get_block_count(piece_idx) {
      let key = (piece_idx, block * BLOCK_SIZE as u32);
      if let Some((peer, _)) = self.requested.remove(&key) {
        self.dec_inflight(&peer);
      }
    }
  }

  /// put a block back in the pool, but only if it's still wanted
  fn requeue(&mut self, piece_idx: u32, offset: u32) {
    if !self.pieces_in_slot.contains(&piece_idx)
      || has_piece(&self.verified_pieces, piece_idx as usize)
    {
      return;
    }
    let key = (piece_idx, offset);
    if self.requested.contains_key(&key) {
      return;
    }
    let offs = self.pending.entry(piece_idx).or_default();
    if !offs.contains(&offset) {
      offs.push(offset);
    }
  }

  fn release_requests_of(&mut self, peer: &PeerHandle) {
    let keys: Vec<(u32, u32)> = self
      .requested
      .iter()
      .filter(|(_, (owner, _))| owner == peer)
      .map(|(k, _)| *k)
      .collect();
    for key in keys {
      self.requested.remove(&key);
      self.requeue(key.0, key.1);
    }
    self.per_peer.remove(peer);
  }

  // requests nobody answered in time go back into the pool
  fn release_stale(&mut self) {
    let now = Instant::now();
    let stale: Vec<(u32, u32)> = self
      .requested
      .iter()
      .filter(|(_, (_, sent_at))| now.duration_since(*sent_at) >= REQUEST_TIMEOUT)
      .map(|(k, _)| *k)
      .collect();

    for key in stale {
      if let Some((peer, _)) = self.requested.remove(&key) {
        self.dec_inflight(&peer);
      }
      self.requeue(key.0, key.1);
    }
  }

  fn update_rates(&mut self) {
    let now = Instant::now();
    let secs = now.duration_since(self.last_sweep).as_secs_f64().max(0.001);
    self.last_sweep = now;

    for r in self.peer_rate.values_mut() {
      let inst = r.blocks as f64 / secs;
      r.per_sec = if r.per_sec == 0.0 {
        inst
      } else {
        r.per_sec * 0.5 + inst * 0.5
      };
      r.blocks = 0;
    }
  }

  /// ~4 seconds of data per peer: slow peers can't hoard blocks
  fn in_flight_limit(&self, peer: &PeerHandle) -> usize {
    let per_sec = self.peer_rate.get(peer).map_or(0.0, |r| r.per_sec);
    ((per_sec * TARGET_QUEUE_SECS).ceil() as usize).clamp(MIN_DEPTH, MAX_DEPTH)
  }

  fn schedule(&mut self) {
    let mut peers = std::mem::take(&mut self.sweep_peers);
    peers.extend(self.unchoked.iter().cloned());
    for peer in peers.drain(..) {
      self.request_peer(&peer);
    }
    self.sweep_peers = peers;
  }

  // fill ONE peer's pipeline up to its adaptive depth
  fn request_peer(&mut self, peer: &PeerHandle) {
    if !self.unchoked.contains(peer) {
      return;
    }

    let limit = self.in_flight_limit(peer);
    let mut inflight = *self.per_peer.get(peer).unwrap_or(&0);
    if inflight >= limit {
      return;
    }
    let has = peer.available_pieces.read().unwrap();

    while inflight < limit {
      let Some((piece, offset)) = self.next_for(&has) else {
        break;
      };

      let length = self.geometry.get_block_length(piece, offset);
      let cmd = PeerCommand::Request(BlockMeta {
        piece_idx: piece,
        offset,
        length,
      });

      match peer.cmd_sender.try_send(cmd) {
        Ok(()) => {
          self
            .requested
            .insert((piece, offset), (peer.clone(), Instant::now()));
          inflight += 1;
        }
        Err(TrySendError::Full(_)) => {
          self.requeue(piece, offset); // peer is busy, try next round
          break;
        }
        Err(TrySendError::Closed(_)) => {
          self.requeue(piece, offset);
          self.unchoked.remove(peer);
          self.release_requests_of(peer);
          return;
        }
      }
    }

    self.per_peer.insert(peer.clone(), inflight);
  }

  // next block this peer can serve: pieces already open first, then open a new one
  fn next_for(&mut self, has: &[u8]) -> Option<(u32, u32)> {
    loop {
      // 1) blocks from pieces that already hold a slot (lowest piece first)
      let mut found: Option<(u32, u32)> = None;
      for (idx, offs) in self.pending.iter_mut() {
        if offs.is_empty() || !has_piece(has, *idx as usize) {
          continue;
        }
        found = Some((*idx, offs.pop().unwrap()));
        break;
      }
      if let Some((idx, offset)) = found {
        if self.pending.get(&idx).is_some_and(|o| o.is_empty()) {
          self.pending.remove(&idx);
        }
        return Some((idx, offset));
      }

      // 2) open a brand new piece this peer has
      let piece = self.pick_new_piece(has)?;
      self.open_piece(piece);
    }
  }

  fn open_piece(&mut self, piece: u32) {
    self.pieces_in_slot.insert(piece);
    // reversed so pop() hands out the lowest offset first
    let offs: Vec<u32> = (0..self.geometry.get_block_count(piece))
      .rev()
      .map(|i| i * BLOCK_SIZE as u32)
      .collect();
    self.pending.insert(piece, offs);
  }

  // Scan only when opening a slot. Rotate the first candidate on ties.
  fn pick_new_piece(&mut self, has: &[u8]) -> Option<u32> {
    if self.pieces_in_slot.len() >= self.max_active_pieces as usize {
      return None;
    }
    let now = Instant::now();
    let mut best = None;
    let mut rarity = u32::MAX;
    // Skip eight ineligible pieces at once. Split the cursor byte across the wrap.
    'scan: for (start, end) in [(self.cursor, self.total_pieces), (0, self.cursor)] {
      for byte in start / 8..end.div_ceil(8).min(has.len() as u32) {
        let i = byte as usize;
        let mut bits = has[i] & self.checked[i] & !self.verified_pieces[i];
        while bits != 0 {
          let bit = bits.leading_zeros();
          bits &= !(0x80 >> bit);
          let idx = byte * 8 + bit;
          if idx < start || idx >= end {
            continue;
          }
          let count = self.availability.counts[idx as usize];
          if count == 0
            || count >= rarity
            || self.pieces_in_slot.contains(&idx)
            || self.cooldown.get(&idx).is_some_and(|t| *t > now)
          {
            continue;
          }
          best = Some(idx);
          rarity = count;
          if count == 1 {
            break 'scan;
          }
        }
      }
    }
    if let Some(idx) = best {
      self.cursor = (idx + 1) % self.total_pieces;
    }
    best
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use std::sync::{Arc, RwLock};

  fn peer(port: u16, bits: u8) -> PeerHandle {
    PeerHandle {
      cmd_sender: tokio::sync::mpsc::channel(2).0,
      addr: ([127, 0, 0, 1], port).into(),
      available_pieces: Arc::new(RwLock::new(vec![bits])),
    }
  }

  #[test]
  fn rarest_first() {
    let mut s = Scheduler::new(tokio::sync::mpsc::unbounded_channel().1, 3 * 32768, 32768);
    let a = peer(1, 255);
    let b = peer(2, 192);
    for p in [&a, &b] {
      s.reducer(TorrentEvent::Connect(p.clone()));
      s.reducer(TorrentEvent::Bitfield(p.clone()));
      s.reducer(TorrentEvent::Bitfield(p.clone()));
    }
    assert!(s.unchoked.is_empty());
    assert_eq!(s.pick_new_piece(&[255]), None);
    for idx in 0..3 {
      s.reducer(TorrentEvent::Missing(idx));
    }
    assert_eq!(s.availability.counts, [2, 2, 1]);
    assert_eq!(s.next_for(&[255]), Some((2, 0)));
    s.reducer(TorrentEvent::Have(b.clone(), 2));
    s.reducer(TorrentEvent::Have(b.clone(), 2));
    s.reducer(TorrentEvent::Have(b.clone(), 9));
    assert_eq!(s.availability.counts, [2, 2, 2]);
    assert_eq!(s.next_for(&[255]), Some((2, 16384)));
    assert_eq!(s.pick_new_piece(&[255]), Some(0));
    assert_eq!(s.pick_new_piece(&[255]), Some(1));
    *b.available_pieces.write().unwrap() = vec![128];
    s.reducer(TorrentEvent::Bitfield(b.clone()));
    assert_eq!(s.availability.counts, [2, 1, 1]);
    s.reducer(TorrentEvent::Ban(b.clone()));
    s.reducer(TorrentEvent::Disconnect(b.clone()));
    s.reducer(TorrentEvent::Connect(peer(2, 0)));
    s.reducer(TorrentEvent::Have(b, 0));
    assert_eq!(s.availability.counts, [1, 1, 1]);
    s.reducer(TorrentEvent::Exists(0, 32768));
    s.reducer(TorrentEvent::PieceFail(1));
    assert_eq!(s.pick_new_piece(&[255]), None);
    s.cooldown.clear();
    assert_eq!(s.pick_new_piece(&[128]), None);
    s.max_active_pieces = 1;
    assert_eq!(s.pick_new_piece(&[255]), None);
  }

  #[test]
  fn rarest_wrap_and_limits() {
    let mut s = Scheduler::new(tokio::sync::mpsc::unbounded_channel().1, 17 * 16384, 16384);
    s.availability.counts.fill(2);
    s.checked.fill(255);
    s.cursor = 9;
    assert_eq!(s.pick_new_piece(&[1, 0, 255]), Some(16));
    assert_eq!(s.pick_new_piece(&[1, 0, 255]), Some(7));
    s.availability.counts[2] = 1;
    assert_eq!(s.pick_new_piece(&[255, 255, 255]), Some(2));
    assert_eq!(s.pick_new_piece(&[0, 0, 127]), None);
    let large = Scheduler::new(
      tokio::sync::mpsc::unbounded_channel().1,
      128 << 20,
      64 << 20,
    );
    assert_eq!(large.max_active_pieces, 1);
  }

  #[test]
  fn late_response_clears_requeued_block() {
    let mut s = Scheduler::new(tokio::sync::mpsc::unbounded_channel().1, 32768, 32768);
    s.open_piece(0);
    assert_eq!(s.next_for(&[128]), Some((0, 0)));
    s.requeue(0, 0);
    s.reducer(TorrentEvent::BlockReceive(BlockMeta {
      piece_idx: 0,
      offset: 0,
      length: 16384,
    }));
    assert_eq!(s.next_for(&[128]), Some((0, 16384)));
    assert_eq!(s.next_for(&[128]), None);
  }
}
