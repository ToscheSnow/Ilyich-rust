use super::pex;
use std::{
  collections::{HashMap, HashSet, VecDeque},
  net::SocketAddr,
  time::{Duration, Instant},
};

use bytes::Bytes;
use tokio::{
  io::AsyncWriteExt,
  net::{
    TcpStream,
    tcp::{OwnedReadHalf, OwnedWriteHalf},
  },
  select,
  sync::mpsc::{Sender, UnboundedReceiver},
  task::JoinHandle,
  time::timeout,
};

use tokio::io::AsyncReadExt;

use tokio::sync::mpsc;

use crate::{
  event::event::TorrentEvent,
  peers::{
    peer::{Peer, PeerCommand, PeerComms, PeerDeps, PeerHandle},
    verify_handshake::{HandshakeRes, verify_handshake},
  },
  pieces::{bitfield::add_piece, piece_manager::PieceManagerMessage},
  recon::Recon,
};

const MAX_PEERS: usize = 128;
const MAX_DIALS: usize = 32;
const MAX_WAITING: usize = 1024;

pub struct PeerRequirements {
  swarm: super::pex_sender::Swarm,
  pex_tx: Sender<pex::Discovery>,
  allow_pex: bool,
  piece_manager_sender: Sender<PieceManagerMessage>,
  recon: Recon<TorrentEvent>,
  total_pieces: u32,
}

pub enum PeerManagerMessage {
  AttemptConnection(Vec<SocketAddr>),
  ConnectionSuccessful(SocketAddr, Box<Peer>),
  ConnectionFailed(SocketAddr),
}

pub struct PeerManager {
  swarm: super::pex_sender::Swarm,
  pex_tx: Sender<pex::Discovery>,
  pex_rx: mpsc::Receiver<pex::Discovery>,
  pex_dials: HashSet<SocketAddr>,
  cooldown: HashMap<SocketAddr, Instant>,
  banned: HashSet<SocketAddr>,
  #[cfg(test)]
  pub test_target: Option<SocketAddr>,
  allow_pex: bool,
  workers: crate::workers::Workers,
  connecting_peers: HashSet<SocketAddr>,
  waiting: VecDeque<SocketAddr>,
  queued: HashSet<SocketAddr>,
  bitfield: Vec<u8>,
  active_peers: HashSet<PeerHandle>,
  handshake_buf: Bytes,

  message_receiver: mpsc::Receiver<PeerManagerMessage>,
  message_sender: mpsc::Sender<PeerManagerMessage>,

  recon_listener: mpsc::UnboundedReceiver<TorrentEvent>,
  recon: Recon<TorrentEvent>,

  piece_manager_sender: Sender<PieceManagerMessage>,
  total_pieces: u32,
}

impl PeerManager {
  fn has_room(&self) -> bool {
    self.connecting_peers.len() < MAX_DIALS
      && self.connecting_peers.len() + self.active_peers.len() < MAX_PEERS
  }

  fn known(&self, addr: &SocketAddr) -> bool {
    self.banned.contains(addr)
      || self.connecting_peers.contains(addr)
      || self.active_peers.iter().any(|p| p.addr == *addr)
  }

  fn enqueue(&mut self, peers: Vec<SocketAddr>) {
    for peer in peers {
      if self.waiting.len() == MAX_WAITING {
        break;
      }
      let addr = SocketAddr::new(peer.ip().to_canonical(), peer.port());
      if addr.port() != 0 && !self.known(&addr) && self.queued.insert(addr) {
        self.waiting.push_back(addr);
      }
    }
  }

  fn dial(&mut self, addr: SocketAddr, from_pex: bool) {
    if self.known(&addr) {
      return;
    }
    if from_pex {
      self.pex_dials.insert(addr);
      pex::debug("accepted", addr);
    }
    self.connecting_peers.insert(addr);
    let requirements = PeerRequirements {
      swarm: self.swarm.clone(),
      pex_tx: self.pex_tx.clone(),
      allow_pex: self.allow_pex,
      piece_manager_sender: self.piece_manager_sender.clone(),
      recon: self.recon.clone(),
      total_pieces: self.total_pieces,
    };
    self.workers.add(Self::connect_peer(
      addr,
      self.handshake_buf.clone(),
      self.message_sender.clone(),
      requirements,
    ));
  }

  fn connect_peer(
    peer_address: SocketAddr,
    handshake_buf: Bytes,
    reply_sender: tokio::sync::mpsc::Sender<PeerManagerMessage>,
    PeerRequirements {
      swarm,
      pex_tx,
      allow_pex,
      piece_manager_sender,
      recon,
      total_pieces,
    }: PeerRequirements,
  ) -> JoinHandle<()> {
    tokio::spawn(async move {
      let Ok(stream) = Self::connect_addr(peer_address).await else {
        let _ = reply_sender
          .send(PeerManagerMessage::ConnectionFailed(peer_address))
          .await;
        return;
      };

      let (mut reader, mut writer) = stream.into_split();

      let Ok(handshake_res) = Self::do_handshake(&mut writer, &mut reader, handshake_buf).await
      else {
        let _ = reply_sender
          .send(PeerManagerMessage::ConnectionFailed(peer_address))
          .await;
        return;
      };

      if !handshake_res.is_successful
        || handshake_res.remote_peer_id.as_deref()
          == Some(super::client::CLIENT_ID_BYTES.as_slice())
      {
        let _ = reply_sender
          .send(PeerManagerMessage::ConnectionFailed(peer_address))
          .await;
        return;
      }

      let deps: PeerDeps = PeerDeps {
        pex_enabled: allow_pex && handshake_res.supports_extensions,
        addr: peer_address,
        socket_reader: reader,
        socket_writer: writer,
        total_pieces,
      };

      let peer_comms: PeerComms = PeerComms {
        swarm,
        pex_tx,
        piece_manager_sender,
        recon,
      };
      //make a new peer here

      let peer: Peer = Peer::new(deps, peer_comms);
      // send a message to peer manager to add it
      let _ = reply_sender
        .send(PeerManagerMessage::ConnectionSuccessful(
          peer_address,
          Box::new(peer),
        ))
        .await;
    })
  }

  async fn do_handshake(
    writer: &mut OwnedWriteHalf,
    reader: &mut OwnedReadHalf,
    handshake_buf: Bytes,
  ) -> Result<HandshakeRes, String> {
    timeout(Duration::from_secs(10), async {
      writer
        .write_all(&handshake_buf)
        .await
        .map_err(|e| e.to_string())?;
      Ok(Self::read_handshake(reader, handshake_buf).await)
    })
    .await
    .map_err(|_| "Handshake timed out".to_string())?
  }

  async fn read_handshake(reader: &mut OwnedReadHalf, sent_bytes: Bytes) -> HandshakeRes {
    let mut received_handshake = [0u8; 68];

    match reader.read_exact(&mut received_handshake).await {
      Ok(_) => verify_handshake(sent_bytes, &received_handshake),
      Err(_) => HandshakeRes::default(),
    }
  }

  async fn connect_addr(addr: SocketAddr) -> Result<TcpStream, String> {
    match timeout(Duration::from_secs(10), TcpStream::connect(addr)).await {
      Ok(Ok(stream)) => {
        return Ok(stream);
      }
      Ok(Err(_)) => {
        return Err(format!("Couldnt connect to peer ❌"));
      }
      Err(_) => {
        return Err(format!("Connection timed out ⏰"));
      }
    }
  }

  fn start_listening(&mut self) {}

  pub fn run(mut self) -> JoinHandle<()> {
    self.start_listening();
    Self::spawn(self)
  }

  pub fn new(
    handshake_buf: Bytes,
    recon: Recon<TorrentEvent>,
    recon_listener: UnboundedReceiver<TorrentEvent>,
    piece_manager_sender: Sender<PieceManagerMessage>,
    total_pieces: u32,
    allow_pex: bool,
  ) -> (Self, tokio::sync::mpsc::Sender<PeerManagerMessage>) {
    let (message_sender, message_receiver) = tokio::sync::mpsc::channel::<PeerManagerMessage>(256);

    let (pex_tx, pex_rx) = mpsc::channel(500);
    let manager: PeerManager = PeerManager {
      pex_tx,
      swarm: Default::default(),
      pex_rx,
      pex_dials: HashSet::new(),
      cooldown: HashMap::new(),
      banned: HashSet::new(),
      #[cfg(test)]
      test_target: None,
      allow_pex,
      workers: Default::default(),
      connecting_peers: HashSet::new(),
      waiting: VecDeque::new(),
      queued: HashSet::new(),
      active_peers: HashSet::new(),
      handshake_buf,
      message_receiver,
      message_sender: message_sender.clone(),
      recon_listener,
      recon,
      piece_manager_sender,
      total_pieces,
      bitfield: vec![0u8; ((total_pieces + 7) >> 3) as usize],
    };

    return (manager, message_sender);
  }

  fn spawn(mut self) -> JoinHandle<()> {
    tokio::spawn(async move {
      loop {
        while self.has_room() {
          let Some(addr) = self.waiting.pop_front() else {
            break;
          };
          self.queued.remove(&addr);
          self.dial(addr, false);
        }
        select! {
          Some(pex::Discovery { origin, addr }) = self.pex_rx.recv(),
            if self.allow_pex && self.has_room() && self.pex_dials.len() < 15 => {
            pex::debug("discovered", addr);
            let eligible = pex::eligible(addr);
            #[cfg(test)]
            let eligible = eligible || self.test_target == Some(addr);
            if !eligible || origin.addr == addr || !self.active_peers.contains(&origin) {
              continue;
            }
            let now = Instant::now();
            self.cooldown.retain(|_, until| *until > now);
            if self.cooldown.contains_key(&addr) || self.cooldown.len() >= 4096 {
              continue;
            }
            self.dial(addr, true);
          }
          res = self.recon_listener.recv() => {
            match res {
              Some(msg) => match msg {
                TorrentEvent::Ban(peer) => {
                  self.banned.insert(peer.addr);
                  self.swarm.write().unwrap().remove(&peer.addr);
                  self.active_peers.remove(&peer);
                  self.cooldown.remove(&peer.addr);
                  let _ = peer.cmd_sender.try_send(PeerCommand::Shutdown);
                }
                TorrentEvent::DownloadComplete => return,
                TorrentEvent::Disconnect(peer) => {
                 if self.active_peers.remove(&peer) {
                   self.swarm.write().unwrap().remove(&peer.addr);
                 }
                }

                TorrentEvent::PieceComplete(piece_idx,_) => {
                  add_piece(&mut self.bitfield, piece_idx as usize);
                  for peer_handle in &self.active_peers {
                   let _ = peer_handle.cmd_sender.try_send(PeerCommand::Have(piece_idx));
                  };
                }

                TorrentEvent::Exists(idx,_len) => {
                  add_piece(&mut self.bitfield, idx as usize);
                }


                _ => {}
              },
              None => break,
            }
          },

          res = self.message_receiver.recv() => {
            match res {
              Some(res) => match res {
                PeerManagerMessage::AttemptConnection(peers) => {
                  self.enqueue(peers);
                }
                PeerManagerMessage::ConnectionFailed(addr) => {
                  if self.pex_dials.remove(&addr) {
                    self.cooldown.insert(addr, Instant::now() + Duration::from_secs(60));
                  }
                  self.connecting_peers.remove(&addr);
                }
                PeerManagerMessage::ConnectionSuccessful(addr, peer) => {
                  self.connecting_peers.remove(&addr);
                  let from_pex = self.pex_dials.remove(&addr);
                  if self.banned.contains(&addr) { continue; }
                  if from_pex { pex::debug("handshaken", addr); }
                  let handle = peer.get_peer_handle();
                  let bitfield = Bytes::copy_from_slice(&self.bitfield);
                  let _ = handle.cmd_sender.try_send(PeerCommand::SendBitfield(bitfield));
                  if self.allow_pex && pex::eligible(addr) {
                    self.swarm.write().unwrap().insert(addr);
                  }
                  self.active_peers.insert(handle.clone());
                  self.recon.announce(TorrentEvent::Connect(handle));
                  self.workers.add(peer.run());
                }
              },
              None => break,
            }
          }
        }
      }
    })
  }
}

#[test]
fn bounded_tracker_dials() {
  let (recon, receivers) = crate::event::get_event_receivers::build();
  let (mut manager, _) = PeerManager::new(
    Bytes::new(),
    recon,
    receivers.peers_rx,
    mpsc::channel(1).0,
    1,
    false,
  );
  manager.enqueue(vec![
    "[::ffff:127.0.0.1]:1".parse().unwrap(),
    "127.0.0.1:1".parse().unwrap(),
  ]);
  assert_eq!(manager.waiting.len(), 1);
  manager.enqueue(
    (1..=2000)
      .map(|port| SocketAddr::from(([127, 0, 0, 1], port)))
      .collect(),
  );
  assert_eq!(manager.waiting.len(), MAX_WAITING);
  manager
    .connecting_peers
    .extend(manager.waiting.iter().take(MAX_DIALS).copied());
  assert!(!manager.has_room());
}
