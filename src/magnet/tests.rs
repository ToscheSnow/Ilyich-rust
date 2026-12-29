use super::*;
use crate::{peers::extensions, torrent::Torrent};
use std::{fs, net::SocketAddr, time::Duration};
use tokio::{
  io::{AsyncReadExt, AsyncWriteExt},
  net::{TcpListener, TcpStream},
  time::timeout,
};

async fn listen() -> TcpListener {
  TcpListener::bind("127.0.0.1:0").await.unwrap()
}

async fn tracker(server: &TcpListener, addr: SocketAddr) -> String {
  trackers(server, &[addr]).await
}

async fn trackers(server: &TcpListener, addresses: &[SocketAddr]) -> String {
  let (mut socket, _) = server.accept().await.unwrap();
  let mut request = Vec::new();
  while !request.ends_with(b"\r\n\r\n") {
    request.push(socket.read_u8().await.unwrap())
  }
  let mut body = format!("d5:peers{}:", 6 * addresses.len()).into_bytes();
  for addr in addresses {
    body.extend([127, 0, 0, 1]);
    body.extend(addr.port().to_be_bytes());
  }
  body.push(b'e');
  socket
    .write_all(
      format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
      )
      .as_bytes(),
    )
    .await
    .unwrap();
  socket.write_all(&body).await.unwrap();
  String::from_utf8(request).unwrap()
}

async fn connect(server: &TcpListener) -> TcpStream {
  let (mut peer, _) = server.accept().await.unwrap();
  let mut buf = [0; 68];
  peer.read_exact(&mut buf).await.unwrap();
  buf[48..].fill(7);
  peer.write_all(&buf).await.unwrap();
  peer
}

async fn read(peer: &mut TcpStream) -> Vec<u8> {
  let len = peer.read_u32().await.unwrap();
  let mut msg = vec![0; len as usize];
  peer.read_exact(&mut msg).await.unwrap();
  msg
}

async fn metadata(server: &TcpListener, info: &[u8]) {
  let mut peer = connect(server).await;
  assert_eq!(read(&mut peer).await, &extensions::handshake(true)[4..]);
  let size = info.len();
  peer
    .write_all(&extensions::frame(
      0,
      format!("d1:md11:ut_metadatai9ee13:metadata_sizei{size}ee").as_bytes(),
    ))
    .await
    .unwrap();
  assert_eq!(&read(&mut peer).await[..2], &[20, 9]);
  let mut payload = format!("d8:msg_typei1e5:piecei0e10:total_sizei{size}ee").into_bytes();
  payload.extend(info);
  peer
    .write_all(&extensions::frame(1, &payload))
    .await
    .unwrap();
}

async fn seed(server: &TcpListener) {
  let mut peer = connect(server).await;
  peer
    .write_all(&[0, 0, 0, 2, 5, 128, 0, 0, 0, 1, 1])
    .await
    .unwrap();
  loop {
    let msg = read(&mut peer).await;
    if msg[0] == 6 {
      assert_eq!(&msg[9..], &3u32.to_be_bytes());
      peer
        .write_all(b"\0\0\0\x0c\x07\0\0\0\0\0\0\0\0abc")
        .await
        .unwrap();
      break;
    }
  }
}

fn sample(private: &str) -> Vec<u8> {
  let mut data = b"d6:lengthi3e4:name1:x12:piece lengthi3e6:pieces20:".to_vec();
  data.extend(get_info_hash(b"abc"));
  data.extend(private.as_bytes());
  data.push(b'e');
  data
}

#[tokio::test]
async fn file_and_magnet() {
  timeout(Duration::from_secs(10), async {
    let tracker_socket = listen().await;
    let server = listen().await;
    let addr = server.local_addr().unwrap();
    let url = format!(
      "http://{}/announce?token=xyz",
      tracker_socket.local_addr().unwrap()
    );
    let info = sample("");
    let hash = get_info_hash(&info);
    let input = format!(
      "magnet:?xt=urn:btih:{}&tr={url}&dn=wrong",
      hex::encode(hash)
    );
    let dir = std::env::temp_dir().join(format!("ilyich-{}", rand::random::<u64>()));
    let folder = dir.join("magnet");
    let fixture = async {
      assert!(tracker(&tracker_socket, addr).await.contains("left=1&"));
      metadata(&server, &info).await;
    };
    let (result, _) = tokio::join!(resolve(&input, &folder), fixture);
    let file = result.unwrap();
    let ordinary = wrap(&info, &[url], hash).unwrap();
    assert_eq!(file, ordinary);
    for (folder, file) in [(folder.clone(), file), (dir.join("torrent"), ordinary)] {
      let torrent = Torrent::new(file, &folder).await.unwrap();
      let seeder = async {
        assert!(
          tracker(&tracker_socket, addr)
            .await
            .contains("token=xyz&info_hash=")
        );
        seed(&server).await;
      };
      let (result, _) = tokio::join!(torrent.run(), seeder);
      result.unwrap();
      assert_eq!(fs::read(folder.join("x")).unwrap(), b"abc");
      assert!(!folder.join("wrong").exists());
    }
    let cached = resolve(&input, &folder).await.unwrap();
    Torrent::new(cached, &folder)
      .await
      .unwrap()
      .run()
      .await
      .unwrap();
    assert_eq!(fs::read(cache::path(&folder, hash)).unwrap(), info);
    fs::remove_dir_all(dir).unwrap();
  })
  .await
  .unwrap()
}

#[tokio::test]
async fn failure_reason() {
  let listener = listen().await;
  let url = format!("http://{}", listener.local_addr().unwrap());
  let server = async {
    let (mut socket, _) = listener.accept().await.unwrap();
    let mut request = Vec::new();
    while !request.ends_with(b"\r\n\r\n") {
      request.push(socket.read_u8().await.unwrap());
    }
    socket
      .write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\nd14:failure reason6:deniede")
      .await
      .unwrap();
    socket.shutdown().await.unwrap();
  };
  let client = reqwest::Client::new();
  let (_, res) = tokio::join!(
    server,
    crate::trackers::http_tracker::announce(&client, &url)
  );
  assert_eq!(res.unwrap_err(), "denied");
}

#[tokio::test]
async fn receive_only_pex() {
  timeout(Duration::from_secs(8), async {
    for (flag, public) in [
      ("", true),
      ("7:privatei0e", true),
      ("7:privatei1e", false),
      ("7:privatei2e", false),
    ] {
      let t = listen().await;
      let a = listen().await;
      let b = listen().await;
      let info = sample(flag);
      let hash = get_info_hash(&info);
      let url = format!("http://{}/announce", t.local_addr().unwrap());
      let dir = std::env::temp_dir().join(format!("ilyich-{}", rand::random::<u64>()));
      let input = format!("magnet:?xt=urn:btih:{}&tr={url}", hex::encode(hash));
      let file = match flag {
        "7:privatei1e" | "7:privatei0e" => {
          let fixture = async {
            tracker(&t, a.local_addr().unwrap()).await;
            metadata(&a, &info).await;
          };
          let (data, _) = tokio::join!(resolve(&input, &dir), fixture);
          let fresh = data.unwrap();
          let cached = resolve(&input, &dir).await.unwrap();
          assert_eq!(fresh, cached);
          if public { fresh } else { cached }
        }
        _ => wrap(&info, &[url], hash).unwrap(),
      };
      let mut torrent = Torrent::new(file, &dir).await.unwrap();
      torrent.allow_test_target(b.local_addr().unwrap());
      let swarm = async {
        tracker(&t, a.local_addr().unwrap()).await;
        let mut origin = connect(&a).await;
        assert_eq!(read(&mut origin).await[0], 5);
        if public {
          assert_eq!(read(&mut origin).await, &extensions::handshake(false)[4..]);
        }
        origin
          .write_all(&extensions::frame(0, b"d1:md6:ut_pexi8eee"))
          .await
          .unwrap();
        let mut added = b"d5:added6:\x7f\0\0\x01".to_vec();
        added.extend(b.local_addr().unwrap().port().to_be_bytes());
        added.push(b'e');
        origin
          .write_all(&extensions::frame(2, &added))
          .await
          .unwrap();
        if public {
          seed(&b).await;
          println!("Public: tracker -> A -> PEX -> B -> verified payload");
        } else {
          assert!(
            timeout(Duration::from_millis(200), b.accept())
              .await
              .is_err()
          );
          assert!(
            timeout(Duration::from_millis(50), origin.read_u8())
              .await
              .is_err()
          );
          println!("Restricted {flag}: no advertisement or dial");
          origin
            .write_all(&[0, 0, 0, 2, 5, 128, 0, 0, 0, 1, 1])
            .await
            .unwrap();
          while read(&mut origin).await[0] != 6 {}
          origin
            .write_all(b"\0\0\0\x0c\x07\0\0\0\0\0\0\0\0abc")
            .await
            .unwrap();
        }
      };
      let (result, _) = tokio::join!(torrent.run(), swarm);
      result.unwrap();
      assert_eq!(fs::read(dir.join("x")).unwrap(), b"abc");
      fs::remove_dir_all(dir).unwrap();
    }
  })
  .await
  .unwrap()
}

#[tokio::test]
async fn mismatch_repair_and_cancel() {
  timeout(Duration::from_secs(5), async {
    let t = listen().await;
    let bad = listen().await;
    let good = listen().await;
    let slow = listen().await;
    let info = sample("");
    let hash = get_info_hash(&info);
    let input = format!(
      "magnet:?xt=urn:btih:{}&tr=http://{}/announce",
      hex::encode(hash),
      t.local_addr().unwrap()
    );
    let dir = std::env::temp_dir().join(format!("ilyich-{}", rand::random::<u64>()));
    fs::create_dir(&dir).unwrap();
    let path = cache::path(&dir, hash);
    fs::write(&path, b"corrupt").unwrap();
    let fixture = async {
      trackers(
        &t,
        &[
          bad.local_addr().unwrap(),
          good.local_addr().unwrap(),
          slow.local_addr().unwrap(),
        ],
      )
      .await;
      let mut stalled = connect(&slow).await;
      assert_eq!(read(&mut stalled).await, &extensions::handshake(true)[4..]);
      metadata(&bad, &sample("7:privatei1e")).await;
      tokio::time::sleep(Duration::from_millis(30)).await;
      metadata(&good, &info).await;
      assert_eq!(stalled.read(&mut [0]).await.unwrap(), 0);
    };
    let (result, _) = tokio::join!(resolve(&input, &dir), fixture);
    result.unwrap();
    assert_eq!(fs::read(&path).unwrap(), info);
    let moved = dir.with_extension("moved");
    fs::rename(&dir, &moved).unwrap();
    resolve(&input, &moved).await.unwrap();
    fs::remove_dir_all(moved).unwrap();
  })
  .await
  .unwrap();
}

#[tokio::test]
async fn shutdown_in_flight() {
  timeout(Duration::from_secs(5), async {
    let t = listen().await;
    let a = listen().await;
    let info = sample("");
    let url = format!("http://{}/a", t.local_addr().unwrap());
    let file = wrap(&info, &[url], get_info_hash(&info)).unwrap();
    let dir = std::env::temp_dir().join(format!("ilyich-{}", rand::random::<u64>()));
    let torrent = Torrent::new(file, &dir).await.unwrap();
    let run = tokio::spawn(torrent.run());
    tracker(&t, a.local_addr().unwrap()).await;
    let mut peer = connect(&a).await;
    assert_eq!(read(&mut peer).await[0], 5);
    assert_eq!(read(&mut peer).await[0], 20);
    run.abort();
    assert!(run.await.unwrap_err().is_cancelled());
    assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
    fs::remove_dir_all(dir).unwrap();
  })
  .await
  .unwrap()
}

#[tokio::test]
async fn no_discovery() {
  let input = format!("magnet:?xt=urn:btih:{}", "0".repeat(40));
  assert!(
    resolve(&input, Path::new("."))
      .await
      .unwrap_err()
      .contains("DHT")
  );
}

#[tokio::test]
async fn multi_file_resume_and_paths() {
  let mut info=b"d5:filesld6:lengthi1e4:pathl1:aeed6:lengthi2e4:pathl1:d1:beee4:name4:root12:piece lengthi3e6:pieces20:".to_vec();
  info.extend(get_info_hash(b"abc"));
  info.push(b'e');
  let hash = get_info_hash(&info);
  let file = wrap(&info, &["http://127.0.0.1:1".into()], hash).unwrap();
  let dir = std::env::temp_dir().join(format!("ilyich-{}", rand::random::<u64>()));
  fs::create_dir_all(dir.join("d")).unwrap();
  fs::write(dir.join("a"), b"a").unwrap();
  fs::write(dir.join("d/b"), b"bc").unwrap();
  let torrent = Torrent::new(file.clone(), &dir).await.unwrap();
  timeout(Duration::from_secs(3), torrent.run())
    .await
    .unwrap()
    .unwrap();
  assert!(!dir.join("root").exists());
  #[cfg(unix)]
  {
    fs::remove_file(dir.join("a")).unwrap();
    std::os::unix::fs::symlink(dir.join("d/b"), dir.join("a")).unwrap();
    assert!(Torrent::new(file, &dir).await.is_err());
  }
  fs::remove_dir_all(dir).unwrap();
}

#[test]
fn invalid_metadata() {
  for input in [
    "d6:lengthi-1e4:name1:x12:piece lengthi1e6:pieces0:e",
    "d6:lengthi1e4:name1:x12:piece lengthi0e6:pieces0:e",
    "d6:lengthi1e4:name1:x12:piece lengthi1e6:pieces0:e",
    "d5:filesld6:lengthi1e4:pathl2:..eee4:name1:x12:piece lengthi1e6:pieces20:01234567890123456789e",
  ] {
    assert!(
      cache::verify(
        &Bytes::from_static(input.as_bytes()),
        get_info_hash(input.as_bytes())
      )
      .is_err()
    );
  }
  assert!(BencodeDecoder::new(vec![b'l'; 100000]).parse().is_err());
}
