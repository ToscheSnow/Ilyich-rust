use crate::{
  file_parsing::{
    get_meta::get_meta, info_hash::get_info_hash, parser_decoder::BencodeDecoder,
    parser_types::BencodeVal,
  },
  peers::extensions::MAX_METADATA,
};
use bytes::Bytes;
use std::{
  fs::{self, OpenOptions},
  io::{self, Read, Write},
  path::{Path, PathBuf},
};

pub fn verify(data: &Bytes, hash: [u8; 20]) -> Result<(), String> {
  if data.len() > MAX_METADATA || get_info_hash(data) != hash {
    return Err("Metadata hash or size mismatch".into());
  }
  let BencodeVal::Dict(info) = BencodeDecoder::new(data.clone()).parse()? else {
    return Err("Expected info dictionary".into());
  };
  get_meta(&info, hash)?;
  Ok(())
}

pub fn path(dir: &Path, hash: [u8; 20]) -> PathBuf {
  dir.join(format!(".ilyich-{}.info", hex::encode(hash)))
}

fn regular(path: &Path) -> io::Result<()> {
  let meta = fs::symlink_metadata(path)?;
  if !meta.is_file() {
    return Err(io::Error::other("Unsafe metadata cache path"));
  }
  #[cfg(unix)]
  {
    use std::os::unix::fs::MetadataExt;
    if meta.nlink() != 1 {
      return Err(io::Error::other("Shared metadata cache file"));
    }
  }
  Ok(())
}

pub fn read(path: &Path, hash: [u8; 20]) -> Option<Bytes> {
  regular(path).ok()?;
  let mut data = Vec::new();
  let mut opts = OpenOptions::new();
  opts.read(true);
  #[cfg(unix)]
  {
    use std::os::unix::fs::OpenOptionsExt;
    // O_NOFOLLOW also rejects a link swapped in after symlink_metadata.
    #[cfg(target_vendor = "apple")]
    opts.custom_flags(0x100);
    #[cfg(target_os = "linux")]
    opts.custom_flags(0o400000);
  }
  opts
    .open(path)
    .ok()?
    .take(MAX_METADATA as u64 + 1)
    .read_to_end(&mut data)
    .ok()?;
  let data = Bytes::from(data);
  verify(&data, hash).ok()?;
  Some(data)
}

pub fn write(path: &Path, data: &[u8]) -> io::Result<()> {
  let dir = path
    .parent()
    .ok_or_else(|| io::Error::other("Missing cache folder"))?;
  fs::create_dir_all(dir)?;
  let mut opts = OpenOptions::new();
  opts.write(true).create_new(true);
  #[cfg(unix)]
  {
    use std::os::unix::fs::OpenOptionsExt;
    opts.mode(0o600);
  }
  let temp = dir.join(format!(".ilyich-{:032x}.tmp", rand::random::<u128>()));
  let mut file = opts.open(&temp)?;
  let result = (|| {
    file.write_all(data)?;
    file.sync_all()?;
    drop(file);
    match regular(path) {
      Ok(()) => {}
      Err(e) if e.kind() == io::ErrorKind::NotFound => {}
      Err(e) => return Err(e),
    }
    fs::rename(&temp, path)
  })();
  if result.is_err() {
    let _ = fs::remove_file(temp);
  }
  result
}

#[test]
fn portable_cache() {
  let data = b"d6:lengthi1e4:name1:x12:piece lengthi1e6:pieces20:01234567890123456789e";
  let hash = get_info_hash(data);
  let dir = std::env::temp_dir().join(format!("ilyich-{}", rand::random::<u64>()));
  let file = path(&dir, hash);
  write(&file, data).unwrap();
  assert_eq!(read(&file, hash).unwrap().as_ref(), data);
  assert!(read(&file, [0; 20]).is_none());
  assert!(read(&path(&dir.join("other"), hash), hash).is_none());
  fs::write(&file, b"bad").unwrap();
  assert!(read(&file, hash).is_none());
  write(&file, data).unwrap();
  assert!(read(&file, hash).is_some());
  #[cfg(unix)]
  {
    let link = dir.join("link");
    std::os::unix::fs::symlink(&file, &link).unwrap();
    assert!(read(&link, hash).is_none());
    assert!(write(&link, b"bad").is_err());
    assert_eq!(fs::read(file).unwrap(), data);
  }
  let bad = b"d6:lengthi1e4:name2:..12:piece lengthi1e6:pieces20:01234567890123456789e";
  assert!(verify(&Bytes::from_static(bad), get_info_hash(bad)).is_err());
  fs::remove_dir_all(dir).unwrap();
}
