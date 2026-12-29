use super::parser_types::{BencodeDict, BencodeVal};
use crate::file_worker::{FileLayout, TorrentFile, TorrentMetadata};

fn component(value: Option<&BencodeVal>) -> Result<String, String> {
  let Some(BencodeVal::Bytes(bytes)) = value else {
    return Err("Missing path component".into());
  };
  let name = std::str::from_utf8(bytes).map_err(|_| "Invalid filename")?;
  let lower = name.to_ascii_lowercase();
  if name.is_empty()
    || matches!(name, "." | "..")
    || name.contains(['/', '\\', ':', '\0'])
    || name.ends_with(['.', ' '])
    || (lower.starts_with(".ilyich-") && lower.ends_with(".info"))
  {
    return Err("Unsafe path component".into());
  }
  Ok(name.to_owned())
}

fn length(dict: &BencodeDict) -> Result<u64, String> {
  match dict.get("length") {
    Some(BencodeVal::Int(n)) if *n >= 0 => Ok(*n as u64),
    _ => Err("Invalid file length".into()),
  }
}

pub fn get_meta(info: &BencodeDict, info_hash: [u8; 20]) -> Result<TorrentMetadata, String> {
  let name = component(info.get("name"))?;
  let piece_length = match info.get("piece length") {
    Some(BencodeVal::Int(n)) if (1..=64 * 1024 * 1024).contains(n) => *n as u32,
    _ => return Err("Invalid or oversized piece length".into()),
  };
  let Some(BencodeVal::Bytes(piece_hashes)) = info.get("pieces") else {
    return Err("Missing piece hashes".into());
  };
  // None is reserved for malformed privacy flags. Only Some(0) enables PEX.
  let private = match info.get("private") {
    None | Some(BencodeVal::Int(0)) => Some(0),
    Some(BencodeVal::Int(1)) => Some(1),
    _ => None,
  };
  let (layout, total) = match (info.get("length"), info.get("files")) {
    (Some(_), None) => {
      let length = length(info)?;
      (FileLayout::SingleFileLayout { length }, length)
    }
    (None, Some(BencodeVal::List(entries))) => {
      let mut files = Vec::new();
      let mut total = 0u64;
      let mut paths = std::collections::BTreeSet::new();
      for entry in entries {
        let BencodeVal::Dict(file) = entry else {
          return Err("Invalid file".into());
        };
        let length = length(file)?;
        total = total.checked_add(length).ok_or("Torrent length overflow")?;
        let Some(BencodeVal::List(parts)) = file.get("path") else {
          return Err("Invalid file path".into());
        };
        let path = parts
          .iter()
          .map(|v| component(Some(v)))
          .collect::<Result<Vec<_>, _>>()?;
        if path.is_empty() || !paths.insert(path.clone()) {
          return Err("Empty or duplicate path".into());
        }
        files.push(TorrentFile { length, path });
      }
      if paths
        .iter()
        .zip(paths.iter().skip(1))
        .any(|(a, b)| b.starts_with(a))
      {
        return Err("Conflicting paths".into());
      }
      (FileLayout::MultiFileLayout { files }, total)
    }
    _ => return Err("Expected exactly one file layout".into()),
  };
  let count = total.div_ceil(piece_length as u64);
  if total == 0 || count > u32::MAX as u64 || count * 20 != piece_hashes.len() as u64 {
    return Err("Invalid length or piece hash count".into());
  }
  Ok(TorrentMetadata {
    name,
    info_hash,
    piece_length,
    piece_hashes: piece_hashes.clone(),
    private,
    layout,
  })
}
