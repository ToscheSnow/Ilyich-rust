use crate::file_parsing::{parser_decoder::BencodeDecoder, parser_types::BencodeVal};
use crate::trackers::parsePeerAddress::{parse_ipv4_peer_address, parse_ipv6_peer_address};
use std::net::SocketAddr;

pub fn parse(payload: &[u8]) -> Vec<SocketAddr> {
  let mut peers = Vec::new();
  let Ok(BencodeVal::Dict(dict)) = BencodeDecoder::new(payload.to_vec()).parse() else {
    return peers;
  };
  for (key, flags, stride) in [("added", "added.f", 6), ("added6", "added6.f", 18)] {
    let Some(BencodeVal::Bytes(bytes)) = dict.get(key) else {
      continue;
    };
    if bytes.is_empty() || bytes.len() % stride != 0 {
      continue;
    }
    if let Some(value) = dict.get(flags)
      && !matches!(value,BencodeVal::Bytes(b) if b.len()==bytes.len()/stride)
    {
      continue;
    }
    let parsed = if stride == 6 {
      parse_ipv4_peer_address(bytes.clone())
    } else {
      parse_ipv6_peer_address(bytes.clone())
    };
    if let Ok(entries) = parsed {
      peers.extend(entries)
    }
  }
  peers
}

#[test]
fn pex_addresses() {
  let mut msg = b"d5:added6:".to_vec();
  msg.extend(hex::decode("c0a8010a1ae1").unwrap());
  msg.extend(b"7:added.f1:\x006:added618:");
  msg.extend(hex::decode("20010db80000000000000000000000011ae1").unwrap());
  msg.push(b'e');
  assert_eq!(
    parse(&msg),
    [
      "192.168.1.10:6881".parse::<SocketAddr>().unwrap(),
      "[2001:db8::1]:6881".parse().unwrap()
    ]
  );
  for bad in [
    &b"d5:added1:xe"[..],
    b"d5:added6:abcdef7:added.f0:e",
    b"",
    b"de",
  ] {
    assert!(parse(bad).is_empty());
  }
}

pub struct Discovery {
  pub origin: super::peer::PeerHandle,
  pub addr: SocketAddr,
}

pub fn debug(event: &str, addr: SocketAddr) {
  if std::env::var("ILYICH_PEX_DEBUG").as_deref() == Ok("1") {
    eprintln!("PEX {event} {addr}");
  }
}

pub fn eligible(addr: SocketAddr) -> bool {
  let ip = addr.ip().to_canonical();
  if addr.port() == 0 || ip.is_multicast() || ip.is_loopback() || ip.is_unspecified() {
    return false;
  }
  match ip {
    std::net::IpAddr::V4(ip) => {
      let [a, b, ..] = ip.octets();
      !ip.is_private()
        && !ip.is_link_local()
        && !ip.is_documentation()
        && a != 0
        && a < 224
        && !(a == 100 && (64..128).contains(&b))
        && !(a == 198 && (18..=19).contains(&b))
    }
    std::net::IpAddr::V6(ip) => {
      ip.segments()[0] & 0xe000 == 0x2000 && ip.segments()[..2] != [0x2001, 0xdb8]
    }
  }
}

#[test]
fn admission() {
  for bad in [
    "[::ffff:192.168.1.10]:6881",
    "[::1]:1",
    "[ff02::1]:80",
    "0.0.0.0:80",
    "1.2.3.4:0",
    "169.254.1.2:4",
    "[fd00::2]:10",
  ] {
    assert!(!eligible(bad.parse().unwrap()));
  }
  assert!(eligible("1.2.3.4:6881".parse().unwrap()));
}
