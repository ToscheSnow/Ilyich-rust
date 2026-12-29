use crate::{
  peers::client::CLIENT_ID_BYTES,
  stats::TransferStats,
  trackers::{
    http_tracker::{TrackerAnnounceArgs, announce, announce_url},
    udp_tracker::{TrackerEvent, UdpTracker},
  },
};
use std::{collections::HashSet, net::SocketAddr, time::Duration};
use tokio::{net::UdpSocket, sync::mpsc::Sender, task::JoinSet, time::timeout};

pub fn supported(url: &str) -> bool {
  reqwest::Url::parse(url).is_ok_and(|u| {
    u.has_host()
      && u.fragment().is_none()
      && match u.scheme() {
        "https" | "http" => true,
        "udp" => u.port().is_some_and(|port| port != 0),
        _ => false,
      }
  })
}

async fn udp(url: &str, args: TrackerAnnounceArgs) -> Result<Vec<SocketAddr>, String> {
  let url = reqwest::Url::parse(url).map_err(|_| "Bad UDP URL")?;
  let host = url.host_str().ok_or("Missing host")?;
  let port = url.port().ok_or("Missing UDP port")?;
  let addr = tokio::net::lookup_host((host, port))
    .await
    .map_err(|e| e.to_string())?
    .next()
    .ok_or("UDP resolution failed")?;
  let socket = UdpSocket::bind(if addr.is_ipv4() {
    "0.0.0.0:0"
  } else {
    "[::]:0"
  })
  .await
  .map_err(|e| e.to_string())?;
  socket.connect(addr).await.map_err(|e| e.to_string())?;
  let (mut id, packet) = UdpTracker::connect_request_buffer();
  socket.send(&packet).await.map_err(|e| e.to_string())?;
  let mut buf = [0; 65536];
  let mut connected = false;
  loop {
    let n = socket.recv(&mut buf).await.map_err(|e| e.to_string())?;
    match UdpTracker::parse_tracker_event(bytes::Bytes::copy_from_slice(&buf[..n]), addr)? {
      TrackerEvent::ConnectResponse {
        transaction_id,
        connection_id,
        ..
      } if !connected && transaction_id == id => {
        let (next, packet) = UdpTracker::announce_request_buffer(
          rand::random(),
          connection_id,
          args.clone(),
          TransferStats {
            downloaded: 0,
            uploaded: 0,
            left: 1,
          },
        )?;
        id = next;
        connected = true;
        socket.send(&packet).await.map_err(|e| e.to_string())?;
      }
      TrackerEvent::AnnounceResponse {
        transaction_id,
        peers,
        ..
      } if connected && transaction_id == id => return Ok(peers),
      TrackerEvent::Error {
        transaction_id,
        error_message,
      } if transaction_id == id => return Err(error_message),
      _ => {}
    }
  }
}

// The caller owns the receiver. Dropping this future drops all temporary trackers.
pub async fn discover(
  hash: [u8; 20],
  urls: Vec<String>,
  tx: Sender<SocketAddr>,
  window: Duration,
) -> Result<(), String> {
  let client = reqwest::Client::new();
  let mut seen = HashSet::new();
  let mut jobs = JoinSet::new();
  let mut urls = urls.into_iter().collect::<HashSet<_>>().into_iter();
  let work = async {
    loop {
      while jobs.len() < 16 {
        let Some(url) = urls.next() else { break };
        let client = client.clone();
        let args = TrackerAnnounceArgs {
          info_hash: hash,
          peer_id: *CLIENT_ID_BYTES,
          port: 9090,
        };
        jobs.spawn(async move {
          timeout(Duration::from_secs(15), async {
            if url.starts_with("udp://") {
              udp(&url, args).await
            } else {
              announce(&client, &announce_url(&url, &args, 0, 0, 1, true))
                .await
                .map(|(peers, _)| peers)
            }
          })
          .await
          .map_err(|_| "Tracker timed out".to_string())?
        });
      }
      let Some(result) = jobs.join_next().await else {
        break;
      };
      match result.map_err(|e| e.to_string())? {
        Ok(peers) => {
          for peer in peers {
            let peer = SocketAddr::new(peer.ip().to_canonical(), peer.port());
            if peer.port() != 0 && seen.insert(peer) && tx.send(peer).await.is_err() {
              return Ok(());
            }
            if seen.len() >= 4096 {
              return Ok(());
            }
          }
        }
        Err(reason) => eprintln!(
          "Tracker failed: {}",
          reason
            .chars()
            .take(512)
            .collect::<String>()
            .escape_default()
        ),
      }
    }
    Ok(())
  };
  timeout(window, work).await.unwrap_or(Ok(()))
}

#[tokio::test]
async fn udp_discovery() {
  let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
  let url = format!("udp://{}/announce", server.local_addr().unwrap());
  let (tx, mut rx) = tokio::sync::mpsc::channel(2);
  let tracker = async {
    let mut buf = [0; 128];
    let (_, peer) = server.recv_from(&mut buf).await.unwrap();
    server
      .send_to(&[&[0; 4][..], &buf[12..16], &[1; 8]].concat(), peer)
      .await
      .unwrap();
    let (n, _) = server.recv_from(&mut buf).await.unwrap();
    assert_eq!(n, 98);
    assert_eq!(&buf[64..72], &1u64.to_be_bytes());
    let p = [127, 0, 0, 1, 26, 225];
    server
      .send_to(
        &[&1u32.to_be_bytes()[..], &buf[12..16], &[0; 12], &p, &p].concat(),
        peer,
      )
      .await
      .unwrap();
  };
  let (_, result) = tokio::join!(
    tracker,
    discover([1; 20], vec![url], tx, Duration::from_secs(2))
  );
  result.unwrap();
  assert_eq!(rx.recv().await.unwrap().port(), 6881);
  assert!(rx.recv().await.is_none());
}
