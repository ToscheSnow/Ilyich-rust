use std::path::{Path, PathBuf};

use bytes::Bytes;
use rand::RngExt;
use tokio::{
  select,
  sync::mpsc::{self},
};

use crate::{
  event::get_event_receivers::{self, Receivers},
  file_parsing::{get_meta::get_meta, parser_decoder::BencodeDecoder, parser_types::BencodeVal},
  file_worker::{
    FileLayout::{MultiFileLayout, SingleFileLayout},
    FileWorker,
  },
  peers::{client::CLIENT_ID_BYTES, handshake_buf::handshake_buf, peer_manager::PeerManager},
  pieces::{
    piece_geometry::PieceGeometry,
    piece_manager::{PieceManager, PieceManagerComms, PieceManagerDeps, PieceManagerMessage},
    piece_validator::PieceValidator,
  },
  scheduler::Scheduler,
  server,
  stats::Stats,
  storage_manager::StorageManager,
  trackers::{
    extract_url::extract_tracker_urls,
    http_tracker::{HttpTracker, TrackerAnnounceArgs},
    udp_tracker::UdpTracker,
  },
};

pub struct Torrent {
  workers: crate::workers::Workers,
  piece_manager: PieceManager,
  scheduler: Scheduler,
  peer_manager: PeerManager,
  udp_tracker: UdpTracker,
  http_tracker: HttpTracker,
  stats: Stats,
}

impl Torrent {
  pub async fn new(torrent_file: Bytes, download_dir: &Path) -> std::io::Result<Self> {
    let mut decoder = BencodeDecoder::new(torrent_file.clone());
    let Ok(BencodeVal::Dict(decoded_torrent)) = decoder.parse() else {
      return Err(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        "Couldn't parse the torrent file",
      ));
    };

    let Some(BencodeVal::Dict(info)) = decoded_torrent.get("info") else {
      return Err(std::io::Error::other("Missing info dictionary"));
    };
    let range = decoder
      .info_range
      .take()
      .ok_or_else(|| std::io::Error::other("Missing info bytes"))?;
    let hash = crate::file_parsing::info_hash::get_info_hash(&torrent_file[range]);
    let mut meta = get_meta(info, hash).map_err(std::io::Error::other)?;
    let (http_urls, udp_urls) = extract_tracker_urls(&decoded_torrent);
    // A small hash table should not keep a large file list alive.
    if meta.piece_hashes.len() < torrent_file.len() / 2 {
      meta.piece_hashes = Bytes::copy_from_slice(&meta.piece_hashes);
    }
    drop(decoded_torrent);
    drop(torrent_file);
    drop(decoder);
    let info_hash = meta.info_hash;
    let total_length = match &meta.layout {
      SingleFileLayout { length } => *length,
      MultiFileLayout { files } => files.iter().map(|file| file.length).sum(),
    };

    let total_pieces: u32 = total_length.div_ceil(meta.piece_length as u64) as u32;

    let (
      recon,
      Receivers {
        peers_rx,
        scheduler_rx,
        stats_rx,
      },
    ) = get_event_receivers::build();

    let recon_clone = recon.clone();

    // the piece manager's channel has to exist BEFORE the workers,
    // because storage and validator need a sender to report back 📬
    let (piece_manager_sender, piece_manager_receiver) = mpsc::channel::<PieceManagerMessage>(512);

    let storage_manager = FileWorker::new(&meta, PathBuf::from(download_dir));
    let (storage, storage_tx) =
      StorageManager::new(storage_manager, piece_manager_sender.clone()).await?;
    let mut workers = crate::workers::Workers::default();
    workers.add(storage.run());

    let (validator, validator_tx) = PieceValidator::new(piece_manager_sender.clone());
    workers.add(validator.run());

    let piece_manager_deps = PieceManagerDeps {
      piece_hashes: meta.piece_hashes,
      geometry: PieceGeometry::new(total_length, meta.piece_length),
      piece_length: meta.piece_length as u64,
      total_pieces,
    };

    let piece_manager_comms = PieceManagerComms {
      incoming_rx: piece_manager_receiver,
      storage_tx,
      validator_tx,
      recon,
    };

    let piece_manager = PieceManager::new(piece_manager_deps, piece_manager_comms);

    let (peer_manager, peer_manager_sender) = PeerManager::new(
      handshake_buf(
        Bytes::copy_from_slice(&meta.info_hash),
        CLIENT_ID_BYTES,
        crate::peers::privacy::allow_pex(meta.private),
      ),
      recon_clone,
      peers_rx,
      piece_manager_sender,
      total_pieces as u32,
      crate::peers::privacy::allow_pex(meta.private),
    );

    let stats = Stats::new(total_pieces, total_length, stats_rx);
    let stats_board = stats.get_stats_receiver();

    let scheduler = Scheduler::new(scheduler_rx, total_length, meta.piece_length);

    let tracker_args = TrackerAnnounceArgs {
      info_hash,
      peer_id: *CLIENT_ID_BYTES,
      port: 9090,
    };

    let http_tracker = HttpTracker::new(
      http_urls,
      TrackerAnnounceArgs {
        info_hash,
        peer_id: *CLIENT_ID_BYTES,
        port: 9090,
      },
      stats_board.clone(),
      peer_manager_sender.clone(),
      total_length,
    );

    let udp_tracker = UdpTracker::new(
      udp_urls,
      tracker_args,
      stats_board,
      peer_manager_sender.clone(),
      total_length,
    );

    Ok(Torrent {
      workers,
      piece_manager,
      peer_manager,
      stats,
      udp_tracker,
      scheduler,
      http_tracker,
    })
  }

  pub async fn run(mut self) -> std::io::Result<()> {
    let start = std::time::Instant::now();
    let mut board = self.stats.get_stats_receiver();
    if !cfg!(test) {
      let port = rand::rng().random_range(1000..4000);
      self
        .workers
        .add(server::run(board.clone(), format!("127.0.0.1:{}", port)));
    }
    self.workers.add(self.stats.run());
    let pieces = self.piece_manager.run();
    for tracker in self.http_tracker.run() {
      self.workers.add(tracker);
    }
    self.workers.add(self.udp_tracker.run());
    self.workers.add(self.peer_manager.run());
    self.workers.add(self.scheduler.run());

    let result = select! {
      result = board.wait_for(|snap| snap.verified_bytes == snap.total_bytes) => {
        result.map(|_| println!("Download complete in {:.1}s", start.elapsed().as_secs_f64()))
          .map_err(|_| std::io::Error::other("Stats worker stopped"))
      },
      _ = self.workers.watch(pieces) => Err(std::io::Error::other("Piece worker stopped")),
      result = tokio::signal::ctrl_c() => result,
    };
    self.workers.stop().await;
    result
  }
}

#[cfg(test)]
impl Torrent {
  pub fn allow_test_target(&mut self, addr: std::net::SocketAddr) {
    self.peer_manager.test_target = Some(addr);
  }
}
