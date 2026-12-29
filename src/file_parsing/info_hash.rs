use sha1::{Digest, Sha1};

pub fn get_info_hash(raw_info: &[u8]) -> [u8; 20] {
  Sha1::digest(raw_info).into()
}
