use super::{extensions::frame, pex::eligible};
use crate::file_parsing::{
  encoder::BencodeEncoder,
  parser_types::{BencodeDict, BencodeVal},
};
use bytes::Bytes;
use std::{
  collections::BTreeSet,
  net::SocketAddr,
  sync::{Arc, RwLock},
  time::{Duration, Instant},
};

pub type Endpoints = BTreeSet<SocketAddr>;
pub type Swarm = Arc<RwLock<Endpoints>>;

#[derive(Default)]
pub struct View {
  known: Endpoints,
  last: Option<Instant>,
}

struct Update {
  added: Vec<SocketAddr>,
  dropped: Vec<SocketAddr>,
}

fn compact(dict: &mut BencodeDict, key: &str, peers: &[SocketAddr]) {
  let mut v4 = Vec::new();
  let mut v6 = Vec::new();
  for addr in peers {
    match addr {
      SocketAddr::V4(a) => {
        v4.extend(a.ip().octets());
        v4.extend(a.port().to_be_bytes());
      }
      SocketAddr::V6(a) => {
        v6.extend(a.ip().octets());
        v6.extend(a.port().to_be_bytes());
      }
    }
  }
  if !v4.is_empty() {
    dict.insert(key.into(), BencodeVal::Bytes(v4.into()));
  }
  if !v6.is_empty() {
    dict.insert(format!("{key}6"), BencodeVal::Bytes(v6.into()));
  }
}

impl Update {
  fn encode(&self, remote: u8) -> Bytes {
    let mut dict = BencodeDict::new();
    compact(&mut dict, "added", &self.added);
    compact(&mut dict, "dropped", &self.dropped);
    frame(
      remote,
      &BencodeEncoder::new().encode(&BencodeVal::Dict(dict)),
    )
  }
}

impl View {
  pub fn disable(&mut self) {
    // Keep the rate limit across disable/re-enable.
    self.known.clear();
  }

  fn changes(&self, now: Instant, recipient: SocketAddr, connected: &Endpoints) -> Option<Update> {
    if self
      .last
      .is_some_and(|last| now.duration_since(last) < Duration::from_secs(60))
    {
      return None;
    }
    let added: Vec<_> = connected
      .difference(&self.known)
      .copied()
      .filter(|a| *a != recipient && eligible(*a))
      .take(50)
      .collect();
    let dropped: Vec<_> = self.known.difference(connected).copied().take(50).collect();
    if added.is_empty() && dropped.is_empty() {
      return None;
    }
    Some(Update { added, dropped })
  }

  pub fn send(
    &mut self,
    now: Instant,
    recipient: SocketAddr,
    remote: u8,
    swarm: &Swarm,
    tx: &tokio::sync::mpsc::Sender<Bytes>,
  ) {
    let Some(update) = self.changes(now, recipient, &swarm.read().unwrap()) else {
      return;
    };
    if tx.try_send(update.encode(remote)).is_err() {
      return;
    }
    self.last = Some(now);
    self.known.extend(update.added);
    for addr in update.dropped {
      self.known.remove(&addr);
    }
    super::pex::debug("sent update to", recipient);
  }
}

#[test]
fn outgoing_pex() {
  use super::pex::parse;
  let now = Instant::now();
  let recipient = "1.1.1.1:1".parse().unwrap();
  let swarm = Swarm::default();
  {
    let mut peers = swarm.write().unwrap();
    peers.insert(recipient);
    peers.insert("127.0.0.1:1".parse().unwrap());
    for port in 1..=30 {
      peers.insert(SocketAddr::from(([8, 8, 8, 8], port)));
      peers.insert(format!("[2606:4700::1]:{port}").parse().unwrap());
    }
  }
  let mut view = View::default();
  let (tx, mut rx) = tokio::sync::mpsc::channel(2);
  let send = |view: &mut View, secs, id| {
    view.send(now + Duration::from_secs(secs), recipient, id, &swarm, &tx)
  };
  send(&mut view, 0, 9);
  let first = rx.try_recv().unwrap();
  assert_eq!(first[5], 9);
  let added = parse(&first[6..]);
  assert_eq!(added.len(), 50);
  assert!(!added.contains(&recipient));
  send(&mut view, 59, 9);
  assert!(rx.try_recv().is_err());
  send(&mut view, 60, 10);
  let second = rx.try_recv().unwrap();
  assert_eq!(second[5], 10);
  assert_eq!(parse(&second[6..]).len(), 10);
  send(&mut view, 120, 10);
  assert!(rx.try_recv().is_err());
  swarm.write().unwrap().clear();
  send(&mut view, 120, 10);
  let third = rx.try_recv().unwrap();
  let BencodeVal::Dict(dict) =
    crate::file_parsing::parser_decoder::BencodeDecoder::new(third[6..].to_vec())
      .parse()
      .unwrap()
  else {
    panic!()
  };
  assert!(dict.contains_key("dropped") && dict.contains_key("dropped6"));
  assert_eq!(view.known.len(), 10);
  send(&mut view, 180, 10);
  rx.try_recv().unwrap();
  assert!(view.known.is_empty());
  view.disable();
  swarm.write().unwrap().insert("1.1.1.1:2".parse().unwrap());
  send(&mut view, 181, 8);
  assert!(rx.try_recv().is_err());
  send(&mut view, 240, 8);
  assert_eq!(rx.try_recv().unwrap()[5], 8);
}
