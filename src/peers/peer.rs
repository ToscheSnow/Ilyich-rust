use std::{
  collections::HashMap,
  net::SocketAddr,
  sync::{Arc, RwLock},
  time::Instant,
};

use tokio::{
  net::tcp::{OwnedReadHalf, OwnedWriteHalf},
  select,
  sync::mpsc::{self},
};

use bytes::{BufMut, Bytes, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::{
  event::event::TorrentEvent::{self, Unchoke},
  peer_protocol::{PeerEvent, PendingReq},
  peers::parse_peer_event::parse_peer_event,
  pieces::{
    bitfield::{add_piece, count_pieces, has_piece},
    piece_manager::{IncomingRequest, Piece, PieceManagerMessage},
  },
  recon::Recon,
  storage_manager::BlockMeta,
};

pub enum PeerCommand {
  Request(BlockMeta),
  Have(u32),
  SendBlock(BlockMeta, Bytes),
  SendBitfield(Bytes),
  Shutdown,
}

pub struct PeerState {
  // i can not send
  am_choking: bool,
  // i can not receive
  peer_choking: bool,
  // they want something
  peer_interested: bool,
}

impl Default for PeerState {
  fn default() -> Self {
    // based on BEP 3 specification
    PeerState {
      am_choking: true,
      peer_choking: true,
      peer_interested: false,
    }
  }
}

pub struct Peer {
  swarm: super::pex_sender::Swarm,
  view: super::pex_sender::View,
  pex_tx: mpsc::Sender<super::pex::Discovery>,
  pex_enabled: bool,
  extensions: super::extensions::Extensions,
  workers: crate::workers::Workers,
  total_pieces: u32,

  recon: Recon<TorrentEvent>,

  state: PeerState,
  pending_requests: HashMap<(u32, u32), PendingReq>,
  last_prune: Instant,

  available_pieces: Arc<RwLock<Vec<u8>>>,
  available_piece_count: u32,

  from_socket: mpsc::Receiver<Bytes>,
  to_socket: mpsc::Sender<Bytes>,

  cmd_receiver: mpsc::Receiver<PeerCommand>,
  cmd_sender: mpsc::Sender<PeerCommand>,

  peer_handle: PeerHandle,
  piece_manager_sender: tokio::sync::mpsc::Sender<PieceManagerMessage>,
}

use std::hash::{Hash, Hasher};

#[derive(Clone)]
pub struct PeerHandle {
  pub cmd_sender: mpsc::Sender<PeerCommand>,
  pub addr: SocketAddr,
  pub available_pieces: Arc<RwLock<Vec<u8>>>,
}

impl PartialEq for PeerHandle {
  fn eq(&self, other: &Self) -> bool {
    self.addr == other.addr && self.cmd_sender.same_channel(&other.cmd_sender)
  }
}
impl Eq for PeerHandle {}

impl Hash for PeerHandle {
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.addr.hash(state);
  }
}

pub struct PeerDeps {
  pub pex_enabled: bool,
  pub total_pieces: u32,
  pub addr: SocketAddr,
  pub socket_reader: OwnedReadHalf,
  pub socket_writer: OwnedWriteHalf,
}

pub struct PeerComms {
  pub swarm: super::pex_sender::Swarm,
  pub pex_tx: mpsc::Sender<super::pex::Discovery>,
  pub recon: Recon<TorrentEvent>,
  pub piece_manager_sender: mpsc::Sender<PieceManagerMessage>,
}

impl Peer {
  // pub fn start() {}

  pub fn new(
    PeerDeps {
      pex_enabled,
      total_pieces,
      socket_reader,
      socket_writer,
      addr,
    }: PeerDeps,
    PeerComms {
      swarm,
      pex_tx,
      recon,
      piece_manager_sender,
    }: PeerComms,
  ) -> Self {
    let (from_socket_tx, from_socket) = mpsc::channel::<Bytes>(16); // A: reader -> peer
    let (to_socket, to_socket_rx) = mpsc::channel::<Bytes>(64); // B: peer -> writer

    let (cmd_sender, cmd_receiver) = mpsc::channel::<PeerCommand>(1024);

    let available_pieces = Arc::new(RwLock::new(Vec::new()));

    let peer_handle = PeerHandle {
      addr,
      available_pieces: Arc::clone(&available_pieces),
      cmd_sender: cmd_sender.clone(),
    };

    let mut peer: Peer = Peer {
      swarm,
      view: Default::default(),
      pex_tx,
      pex_enabled,
      extensions: Default::default(),
      workers: Default::default(),
      total_pieces,
      recon,
      state: PeerState::default(),
      pending_requests: HashMap::new(),
      last_prune: Instant::now(),
      available_pieces: Arc::clone(&available_pieces),
      available_piece_count: 0,
      from_socket,
      to_socket,
      cmd_receiver,
      cmd_sender,
      peer_handle,
      piece_manager_sender,
    };

    peer
      .workers
      .add(Self::start_incoming_reader(socket_reader, from_socket_tx));
    peer
      .workers
      .add(Self::start_outgoing_writer(socket_writer, to_socket_rx));

    peer
  }

  pub fn run(mut self) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
      let mut tick = tokio::time::interval(std::time::Duration::from_secs(1));
      tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
      loop {
        select! {
          _ = tick.tick(), if self.pex_enabled && self.extensions.pex.is_some() => {
            if let Some(remote) = self.extensions.pex {
              self.view.send(Instant::now(), self.peer_handle.addr, remote, &self.swarm, &self.to_socket);
            }
          }
          _ = self.to_socket.closed() => break,
          cmd = self.cmd_receiver.recv() => match cmd {
            Some(PeerCommand::Shutdown) | None => break,
            Some(cmd) => self.process_cmd(cmd).await,
          },

          msg = self.from_socket.recv() => match msg {
            Some(raw) => match parse_peer_event(raw) {
              Ok(event) => self.process_event(event).await,
              Err(_) => {},
            },
            None => break, // socket reader died 💀
          },
        }
      }
      self.disconnect();
    })
  }

  fn start_outgoing_writer(
    mut writer: OwnedWriteHalf,
    mut to_socket_rx: mpsc::Receiver<Bytes>,
  ) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
      let mut batch = BytesMut::new();
      while let Some(first) = to_socket_rx.recv().await {
        if to_socket_rx.is_empty() {
          if writer.write_all(&first).await.is_err() {
            break;
          }
          continue;
        }
        batch.extend_from_slice(&first);
        while batch.len() < 64 * 1024 {
          match to_socket_rx.try_recv() {
            Ok(more) => batch.extend_from_slice(&more),
            Err(_) => break,
          }
        }
        if writer.write_all(&batch).await.is_err() {
          break;
        }
        batch.clear();
      }
    })
  }

  fn start_incoming_reader(
    mut reader: OwnedReadHalf,
    from_socket_tx: mpsc::Sender<Bytes>,
  ) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
      let mut buf = BytesMut::with_capacity(4096);
      loop {
        let read = tokio::time::timeout(
          std::time::Duration::from_secs(180),
          reader.read_buf(&mut buf),
        )
        .await;
        match read {
          Ok(Ok(0)) | Ok(Err(_)) | Err(_) => {
            break;
          }

          Ok(_) => loop {
            let message = match super::extensions::read_message(&mut buf) {
              Ok(Some(message)) => message,
              Ok(None) => break,
              Err(_) => return,
            };
            if from_socket_tx.send(message).await.is_err() {
              return;
            };
          },
        }
      }
    })
  }

  async fn process_cmd(&mut self, cmd: PeerCommand) {
    match cmd {
      PeerCommand::Request(block_req) => {
        self.request(block_req).await;
      }

      PeerCommand::Have(piece_idx) => {
        self.send_have_req(piece_idx).await;
      }

      PeerCommand::SendBlock(requested_block, bytes) => {
        let block_length = requested_block.length;
        self.recon.announce(TorrentEvent::BlockUpload(block_length));
        self.send_piece(requested_block, &bytes).await;
      }

      PeerCommand::SendBitfield(bitfield) => {
        self.send_bitfield_buf(&bitfield).await;
        if self.pex_enabled {
          let _ = self
            .to_socket
            .send(super::extensions::handshake(false))
            .await;
        }
      }

      PeerCommand::Shutdown => {
        self.disconnect();
      }
    }
  }

  fn disconnect(&mut self) {
    self.pending_requests.clear();

    self
      .recon
      .announce(TorrentEvent::Disconnect(self.peer_handle.clone()));
  }

  async fn process_event(&mut self, message: PeerEvent) {
    match message {
      PeerEvent::CHOKE => {
        self.state.peer_choking = true;
        self.pending_requests.clear();

        // tell recon
        self
          .recon
          .announce(TorrentEvent::Choke(self.peer_handle.clone()));
      }

      //done
      PeerEvent::UNCHOKE => {
        self.state.peer_choking = false;
        self.recon.announce(Unchoke(self.peer_handle.clone()));
        //tell scheduler , stats, peerManager
      }

      // done
      PeerEvent::INTERESTED => {
        self.state.peer_interested = true;
        self.state.am_choking = false;

        self.send_unchoke_req().await;
      }

      // done
      PeerEvent::NotInterested => {
        self.state.peer_interested = false;
        // do nothing
      }

      // done
      PeerEvent::HAVE(piece_idx) => {
        if piece_idx >= self.total_pieces {
          return;
        }
        {
          let mut bitfield = self.available_pieces.write().unwrap();
          if has_piece(&bitfield, piece_idx as usize) {
            return;
          }
          bitfield.resize(self.total_pieces.div_ceil(8) as usize, 0);
          self.available_piece_count += 1;
          add_piece(&mut bitfield, piece_idx as usize);
        }

        self
          .recon
          .announce(TorrentEvent::Have(self.peer_handle.clone(), piece_idx));
        if self.available_piece_count == 1 {
          self.send_interested_req().await;
        }
        if self.available_piece_count == self.total_pieces {
          // tell seeder is there
          self
            .recon
            .announce(TorrentEvent::SeederConnect(self.peer_handle.clone()));
        }
      }

      //done
      PeerEvent::REQUEST(BlockMeta {
        piece_idx,
        offset,
        length,
      }) => {
        // Reject req if we are choking them
        if self.state.am_choking {
          return;
        }

        // Make sure req is not malicious
        if piece_idx >= self.total_pieces
          || length == 0
          || length >= 65536
          || offset.checked_add(length).is_none()
        {
          return;
        }

        //dial piece manager for requested block
        let _ = self
          .piece_manager_sender
          .send(PieceManagerMessage::IncomingRequest(IncomingRequest {
            incoming_request: BlockMeta {
              piece_idx,
              offset,
              length,
            },
            peer: self.peer_handle.clone(),
          }))
          .await;
      }

      //done
      PeerEvent::PIECE {
        piece_idx,
        offset,
        block,
      } => {
        let piece_key = &(piece_idx, offset);

        let Some(req) = self.pending_requests.get(piece_key) else {
          return;
        };
        if req.length as usize != block.len() {
          return;
        }
        self.pending_requests.remove(piece_key);
        {
          self.recon.announce(TorrentEvent::BlockReceive(BlockMeta {
            piece_idx,
            offset,
            length: block.len() as u32,
          }));
        }

        let _ = self
          .piece_manager_sender
          .send(PieceManagerMessage::IncomingBlock(Piece {
            piece_idx,
            offset,
            block,
          }))
          .await;
      }

      //done
      PeerEvent::BITFIELD(bitfield) => {
        if bitfield.len() != self.total_pieces.div_ceil(8) as usize {
          return;
        }
        let mut bits = bitfield.to_vec();
        let tail = self.total_pieces % 8;
        if tail != 0
          && let Some(last) = bits.last_mut()
        {
          *last &= 0xff << (8 - tail);
        }
        {
          let mut curr_bitfield = self.available_pieces.write().unwrap();
          if *curr_bitfield == bits {
            return;
          }
          *curr_bitfield = bits;
          self.available_piece_count = count_pieces(&curr_bitfield) as u32;
        }

        self
          .recon
          .announce(TorrentEvent::Bitfield(self.peer_handle.clone()));
        //Send interested Req;
        self.send_interested_req().await;

        // announce to the subs
        if self.available_piece_count as u32 == self.total_pieces {
          self
            .recon
            .announce(TorrentEvent::SeederConnect(self.peer_handle.clone()));
        }
      }

      //will not be used
      PeerEvent::CANCEL(_) => {
        // not implemented and not important
        return;
      }

      //done for now
      PeerEvent::PORT(_) => {
        // println!("Found a dht port :{dht_port}");
        return;
      }

      PeerEvent::EXTENDED(id, payload) => {
        if !self.pex_enabled {
          return;
        }
        if id == 0 {
          let _ = self.extensions.update(&payload, false);
          if self.extensions.pex.is_none() {
            self.view.disable();
          }
        } else if id == super::extensions::PEX && self.extensions.pex.is_some() {
          for addr in super::pex::parse(&payload) {
            let event = super::pex::Discovery {
              origin: self.peer_handle.clone(),
              addr: SocketAddr::new(addr.ip().to_canonical(), addr.port()),
            };
            if self.pex_tx.try_send(event).is_err() {
              break;
            }
          }
        }
      }
    }
  }

  async fn request(&mut self, req: BlockMeta) {
    let BlockMeta {
      piece_idx,
      offset,
      length,
    } = req;

    let mut buf = BytesMut::with_capacity(17);
    buf.put_u32(13);
    buf.put_u8(6);
    buf.put_u32(piece_idx);
    buf.put_u32(offset);
    buf.put_u32(length);

    if self.last_prune.elapsed().as_secs() >= 15 {
      self.last_prune = Instant::now();
      self
        .pending_requests
        .retain(|_, req| req.sent_at.elapsed().as_secs() < 30);
    }
    self.pending_requests.insert(
      (piece_idx, offset),
      PendingReq {
        length,
        sent_at: Instant::now(),
      },
    );

    let _ = self.to_socket.send(buf.freeze()).await;
    // mpsc channel push
  }

  async fn send_interested_req(&mut self) {
    // let buf: [u8; 5] = [0x00, 0x00, 0x00, 0x01, 0x02];
    let mut buf = BytesMut::with_capacity(5);

    buf.put_u32(1);
    buf.put_u8(2);

    // mpsc outgoing push
    let _ = self.to_socket.send(buf.freeze()).await;
  }

  async fn send_bitfield_buf(&mut self, bitfield: &[u8]) {
    let mut buf = BytesMut::with_capacity(bitfield.len() + 1 + 4);

    buf.put_u32((bitfield.len() + 1) as u32);
    buf.put_u8(5);
    buf.extend_from_slice(bitfield);

    let _ = self.to_socket.send(buf.freeze()).await;
  }

  async fn send_have_req(&mut self, piece_idx: u32) {
    let mut have_buf = BytesMut::with_capacity(9);

    have_buf.put_u32(5);
    have_buf.put_u8(4);
    have_buf.put_u32(piece_idx);

    //req queue channel push
    let _ = self.to_socket.send(have_buf.freeze()).await;
  }

  async fn send_piece(&mut self, req: BlockMeta, block_buf: &[u8]) {
    let BlockMeta {
      piece_idx, offset, ..
    } = req;
    let mut buf = BytesMut::with_capacity(4 + 1 + 4 + 4 + block_buf.len());

    buf.put_u32((1 + 4 + 4 + block_buf.len()) as u32);

    buf.put_u8(7);

    buf.put_u32(piece_idx);
    buf.put_u32(offset);

    buf.extend_from_slice(block_buf);

    //req_queue_tx /channel push/send
    let _ = self.to_socket.send(buf.freeze()).await;
  }

  pub fn in_flight() {
    // pending_requests.size
  }

  async fn send_unchoke_req(&mut self) {
    let mut unchoke_buf = BytesMut::with_capacity(5);

    // length afterward is 1
    unchoke_buf.put_u32(1);

    //Unchoke message id is 1
    unchoke_buf.put_u8(1);

    // push into req_queue_tx for the socket
    let _ = self.to_socket.send(unchoke_buf.freeze()).await;
  }

  pub fn get_peer_handle(&self) -> PeerHandle {
    self.peer_handle.clone()
  }
}
