mod event;
mod file_parsing;
mod file_worker;
mod magnet;
mod peer_protocol;
mod peers;
mod pieces;
mod recon;
mod scheduler;
mod stats;
mod storage_manager;
mod torrent;
mod trackers;
mod workers;
// mod ui;
mod server;
mod utils;

use std::{env, path::Path};

use crate::torrent::Torrent;

use mimalloc::MiMalloc;
#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

#[tokio::main]
async fn main() -> std::io::Result<()> {
  let args: Vec<String> = env::args().collect();
  if args.len() < 3 {
    return Err(std::io::Error::other(
      "Usage: ilyich <torrent-file|magnet-uri> <download-dir>",
    ));
  }
  let input = &args[1];
  let dir = Path::new(&args[2]);
  let file = if input
    .get(..7)
    .is_some_and(|s| s.eq_ignore_ascii_case("magnet:"))
  {
    tokio::select! {
      result = magnet::resolve(input, dir) => result.map_err(std::io::Error::other)?,
      _ = tokio::signal::ctrl_c() => return Ok(()),
    }
  } else {
    tokio::fs::read(input).await?.into()
  };
  let torrent = Torrent::new(file, dir).await?;
  torrent.run().await
}
