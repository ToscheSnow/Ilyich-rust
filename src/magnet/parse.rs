use reqwest::Url;

#[derive(Debug)]
pub struct Magnet {
  pub info_hash: [u8; 20],
  pub display_name: Option<String>,
  pub trackers: Vec<String>,
}

fn decode_hash(text: &str) -> Result<[u8; 20], String> {
  let mut hash = [0; 20];
  match text.len() {
    40 => hex::decode_to_slice(text, &mut hash).map_err(|_| "Invalid hexadecimal btih")?,
    32 => {
      let mut buffer = 0u16;
      let mut bits = 0;
      let mut pos = 0;
      for byte in text.bytes().map(|b| b.to_ascii_uppercase()) {
        let digit = match byte {
          b'A'..=b'Z' => byte - b'A',
          b'2'..=b'7' => byte - b'2' + 26,
          _ => return Err("Invalid Base32 btih".into()),
        };
        buffer = (buffer << 5) | digit as u16;
        bits += 5;
        if bits >= 8 {
          bits -= 8;
          hash[pos] = (buffer >> bits) as u8;
          pos += 1;
        }
      }
    }
    _ => return Err("Expected 40 hex or 32 Base32 characters in btih".into()),
  }
  Ok(hash)
}

pub fn parse(input: &str) -> Result<Magnet, String> {
  let url = Url::parse(input).map_err(|_| "Invalid magnet URI")?;
  if url.scheme() != "magnet" || !url.path().is_empty() || url.has_host() {
    return Err("Expected magnet:?xt=...".into());
  }
  let mut hash = None;
  let mut display_name = None;
  let mut trackers = Vec::new();
  for (key, value) in url.query_pairs() {
    match key.as_ref() {
      "xt"
        if value
          .get(..9)
          .is_some_and(|s| s.eq_ignore_ascii_case("urn:btih:")) =>
      {
        let decoded = decode_hash(&value[9..])?;
        if hash.replace(decoded).is_some_and(|prev| prev != decoded) {
          return Err("Conflicting btih topics".into());
        }
      }
      "tr" => trackers.push(value.into_owned()),
      "dn" if display_name.is_none() => display_name = Some(value.into_owned()),
      _ => {}
    }
  }
  Ok(Magnet {
    info_hash: hash.ok_or("Missing v1 btih topic")?,
    display_name,
    trackers,
  })
}

#[test]
fn magnet_topics() {
  let url = format!(
    "magnet:?xt=urn:other:x&xt=URN:BTIH:{}&xt=urn:btih:{}",
    "fF".repeat(20),
    "7".repeat(32)
  );
  let magnet = parse(&url).unwrap();
  assert_eq!(magnet.info_hash, [255; 20]);
  assert!(magnet.trackers.is_empty() && magnet.display_name.is_none());
  assert_eq!(
    decode_hash("aebagbafaydqqcikbmga2dqpcaireeyu").unwrap(),
    std::array::from_fn(|i| i as u8 + 1)
  );
  for bad in ["0".repeat(40), "0".repeat(32), "x".repeat(40), "ab".into()] {
    assert!(parse(&format!("{url}&xt=urn:btih:{bad}")).is_err());
  }
  let m = parse(&format!(
    "{url}&dn=..%2Ffoo+bar&tr=https%3A%2F%2Fa%2Ft%3Fx%3D%252F%26b%3Dc&tr=udp://b:1"
  ))
  .unwrap();
  assert_eq!(m.display_name.as_deref(), Some("../foo bar"));
  assert_eq!(m.trackers, ["https://a/t?x=%2F&b=c", "udp://b:1"]);
}
