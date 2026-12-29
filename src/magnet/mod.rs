mod cache;
mod discovery;
mod fetch;
pub mod parse;

use crate::file_parsing::{
  encoder::BencodeEncoder, info_hash::get_info_hash, parser_types::BencodeVal,
};
use bytes::Bytes;
use std::path::Path;

fn wrap(info: &[u8], trackers: &[String], hash: [u8; 20]) -> Result<Bytes, String> {
  let encoder = BencodeEncoder::new();
  let mut torrent = b"d8:announce".to_vec();
  torrent.extend(encoder.encode(&BencodeVal::String(trackers[0].clone())));
  torrent.extend_from_slice(b"13:announce-list");
  let tiers = trackers
    .iter()
    .map(|url| BencodeVal::List(vec![BencodeVal::String(url.clone())]))
    .collect();
  torrent.extend(encoder.encode(&BencodeVal::List(tiers)));
  torrent.extend_from_slice(b"4:info");
  let start = torrent.len();
  torrent.reserve_exact(info.len() + 1);
  torrent.extend_from_slice(info);
  torrent.push(b'e');
  if get_info_hash(&torrent[start..torrent.len() - 1]) != hash {
    return Err("Wrapped info hash mismatch".into());
  }
  Ok(torrent.into())
}

pub async fn resolve(input: &str, dir: &Path) -> Result<Bytes, String> {
  let magnet = parse::parse(input)?;
  let hash = magnet.info_hash;
  // The magnet name is untrusted and has no role in storage.
  let _display_name = magnet.display_name;
  let trackers: Vec<_> = magnet
    .trackers
    .into_iter()
    .filter(|url| discovery::supported(url))
    .map(|mut url| {
      if let Some(end) = url.find(':') {
        url[..end].make_ascii_lowercase();
      }
      url
    })
    .collect();
  if trackers.is_empty() {
    return Err("No supported tracker for peer discovery. Supply an HTTP(S) or UDP tr parameter. DHT is unavailable.".into());
  }
  let path = cache::path(dir, hash);
  let info = if let Some(data) = cache::read(&path, hash) {
    println!("Verified metadata cache hit");
    data
  } else {
    println!("Fetching magnet metadata…");
    let data = Bytes::from(fetch::fetch(hash, trackers.clone()).await?);
    cache::verify(&data, hash)?;
    println!("Metadata verified");
    if let Err(err) = cache::write(&path, &data) {
      eprintln!("Could not save metadata cache: {err}")
    }
    data
  };
  wrap(&info, &trackers, hash)
}

#[test]
fn wrapped_hash() {
  let info = b"d1:ai1ee";
  let hash = get_info_hash(info);
  assert!(
    wrap(info, &["https://a/t?x=%2F".into()], hash)
      .unwrap()
      .ends_with(b"4:infod1:ai1eee")
  );
  assert!(wrap(info, &["udp://a:1".into()], [0; 20]).is_err());
}

#[cfg(test)]
use crate::file_parsing::parser_decoder::BencodeDecoder;
#[cfg(test)]
mod tests;
