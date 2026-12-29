use tokio::sync::mpsc::UnboundedReceiver;

use crate::{
  event::event::{Topic, TorrentEvent},
  recon::{Recon, ReconBuilder},
};

pub struct Receivers {
  pub peers_rx: UnboundedReceiver<TorrentEvent>,
  pub scheduler_rx: UnboundedReceiver<TorrentEvent>,
  pub stats_rx: UnboundedReceiver<TorrentEvent>,
}

/// Adjust the topic lists to whatever each component actually needs.
pub fn build() -> (Recon<TorrentEvent>, Receivers) {
  let mut b = ReconBuilder::<TorrentEvent>::new();

  let peers_rx = b.subscribe([
    Topic::Connect,
    Topic::SeederConnect,
    Topic::Disconnect,
    Topic::Choke,
    Topic::Unchoke,
    Topic::Ban,
    Topic::IncomingRequest,
    Topic::DownloadComplete,
    Topic::PieceComplete,
    Topic::Exists,
  ]);

  let scheduler_rx = b.subscribe([
    Topic::Have,
    Topic::Missing,
    Topic::Ban,
    Topic::Bitfield,
    Topic::Unchoke,
    Topic::Disconnect,
    Topic::PieceFail,
    Topic::PieceComplete,
    Topic::DownloadComplete,
    Topic::Choke,
    Topic::Unchoke,
    Topic::Exists,
    Topic::BlockReceive,
    Topic::Connect,
  ]);

  let stats_rx = b.subscribe([
    Topic::BlockReceive,
    Topic::BlockUpload,
    Topic::PieceComplete,
    Topic::DownloadComplete,
    Topic::Connect,
    Topic::Disconnect,
    Topic::Choke,
    Topic::SeederConnect,
    Topic::Exists,
    Topic::Unchoke,
    Topic::PieceFail,
    Topic::Ban,
    Topic::Exists,
    Topic::IncomingRequest,
  ]);

  let recon = b.build();

  (
    recon,
    Receivers {
      peers_rx,
      scheduler_rx,
      stats_rx,
    },
  )
}
