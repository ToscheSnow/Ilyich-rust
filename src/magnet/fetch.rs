use super::discovery::discover;
use crate::{
  file_parsing::{parser_decoder::BencodeDecoder, parser_types::BencodeVal},
  peers::{
    client::{BLOCK_SIZE, CLIENT_ID_BYTES},
    extensions::{self, Extensions, METADATA},
    handshake_buf::handshake_buf,
    verify_handshake::verify_handshake,
  },
};
use bytes::{Bytes, BytesMut};
use sha1::{Digest, Sha1};
use std::{
  io::{IsTerminal, Write},
  net::SocketAddr,
  sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
  },
  time::Duration,
};
use tokio::{
  io::{AsyncReadExt, AsyncWriteExt},
  net::TcpStream,
  sync::{Semaphore, mpsc},
  task::JoinSet,
  time::{Instant, interval, timeout_at},
};

const BLOCK: usize = BLOCK_SIZE as usize;
const TIMEOUT: Duration = Duration::from_secs(10);

struct Candidate {
  data: Vec<u8>,
  received: Vec<bool>,
  next: usize,
  count: usize,
}

impl Candidate {
  fn new(size: usize) -> Self {
    Self {
      data: vec![0; size],
      received: vec![false; size.div_ceil(BLOCK)],
      next: 0,
      count: 0,
    }
  }

  fn accept(&mut self, piece: usize, total: usize, block: &[u8]) -> Result<bool, String> {
    if piece >= self.next {
      return Err("Unrequested metadata piece".into());
    }
    if self.received[piece] {
      return Ok(false);
    }
    let start = piece * BLOCK;
    let end = (start + BLOCK).min(self.data.len());
    if total != self.data.len() || block.len() != end - start {
      return Err("Bad metadata length".into());
    }
    self.data[start..end].copy_from_slice(block);
    self.received[piece] = true;
    self.count += 1;
    Ok(true)
  }
}

fn message(remote: u8, kind: u8, piece: usize) -> Bytes {
  extensions::frame(
    remote,
    format!("d8:msg_typei{kind}e5:piecei{piece}ee").as_bytes(),
  )
}

async fn candidate(
  addr: SocketAddr,
  hash: [u8; 20],
  budget: Arc<Semaphore>,
  best: Arc<AtomicUsize>,
) -> Result<Vec<u8>, String> {
  let mut deadline = Instant::now() + TIMEOUT;
  let mut socket = timeout_at(deadline, async {
    let mut socket = TcpStream::connect(addr).await?;
    let sent = handshake_buf(Bytes::copy_from_slice(&hash), CLIENT_ID_BYTES, true);
    socket.write_all(&sent).await?;
    let mut reply = [0; 68];
    socket.read_exact(&mut reply).await?;
    if !verify_handshake(sent, &reply).supports_extensions {
      return Err(std::io::Error::other("Invalid handshake or no extensions"));
    }
    socket.write_all(&extensions::handshake(true)).await?;
    Ok(socket)
  })
  .await
  .map_err(|_| "Handshake timeout")?
  .map_err(|e| e.to_string())?;

  let mut state = Extensions::default();
  let mut buf = BytesMut::with_capacity(32 * 1024);
  let mut current: Option<Candidate> = None;
  let mut _memory = None;
  loop {
    if Instant::now() >= deadline {
      return Err("Metadata timed out".into());
    }
    let Some(msg) = extensions::read_message(&mut buf)? else {
      let n = timeout_at(deadline, socket.read_buf(&mut buf))
        .await
        .map_err(|_| "Metadata timeout")?
        .map_err(|e| e.to_string())?;
      if n == 0 {
        return Err("Metadata peer disconnected".into());
      }
      continue;
    };
    if msg.len() < 2 || msg[0] != 20 {
      continue;
    }
    match msg[1] {
      0 => {
        state.update(&msg[2..], true)?;
        if state.metadata.is_none() && current.is_some() {
          return Err("Metadata disabled".into());
        }
        if let (Some(size), Some(_), None) = (state.size, state.metadata, &current) {
          _memory = Some(
            timeout_at(deadline, budget.acquire_many(size as u32))
              .await
              .map_err(|_| "Metadata memory busy")?
              .map_err(|e| e.to_string())?,
          );
          current = Some(Candidate::new(size));
          deadline = Instant::now() + TIMEOUT;
        }
      }
      METADATA => {
        let Some(remote) = state.metadata else {
          continue;
        };
        let (BencodeVal::Dict(header), used) =
          BencodeDecoder::new(msg.slice(2..)).parse_prefix()?
        else {
          return Err("Invalid header".into());
        };
        let number = |key: &str| match header.get(key) {
          Some(BencodeVal::Int(n)) => usize::try_from(*n).map_err(|_| "Negative metadata field"),
          _ => Err("Missing metadata field"),
        };
        match number("msg_type")? {
          0 => {
            timeout_at(
              deadline,
              socket.write_all(&message(remote, 2, number("piece")?)),
            )
            .await
            .map_err(|_| "Reject timeout")?
            .map_err(|e| e.to_string())?;
          }
          1 => {
            let c = current.as_mut().ok_or("Unexpected metadata")?;
            if c.accept(number("piece")?, number("total_size")?, &msg[2 + used..])? {
              deadline = Instant::now() + TIMEOUT;
              best.fetch_max(c.count, Ordering::Relaxed);
              if c.count == c.received.len() {
                if Sha1::digest(&c.data)[..] != hash {
                  return Err("Metadata hash mismatch".into());
                }
                return Ok(std::mem::take(&mut c.data));
              }
            }
          }
          2 => return Err("Metadata rejected".into()),
          _ => continue,
        }
      }
      _ => continue,
    }
    if let (Some(c), Some(id)) = (&mut current, state.metadata) {
      while c.next < c.received.len() && c.next - c.count < 4 {
        timeout_at(deadline, socket.write_all(&message(id, 0, c.next)))
          .await
          .map_err(|_| "Request timeout")?
          .map_err(|e| e.to_string())?;
        c.next += 1;
      }
    }
  }
}

pub async fn fetch(hash: [u8; 20], urls: Vec<String>) -> Result<Vec<u8>, String> {
  let (tx, mut rx) = mpsc::channel(500);
  let mut discovery = Box::pin(discover(hash, urls, tx, Duration::from_secs(60)));
  let mut jobs = JoinSet::new();
  let mut done = false;
  let mut drained = false;
  let mut attempts = 0;
  let mut last = "No metadata peers returned by trackers".to_string();
  let budget = Arc::new(Semaphore::new(64 * 1024 * 1024));
  let best = Arc::new(AtomicUsize::new(0));
  let start = Instant::now();
  let mut tick = interval(Duration::from_secs(1));
  let terminal = std::io::stderr().is_terminal();
  let result = loop {
    tokio::select! {
      result = &mut discovery, if !done => {
        done = true;
        result?;
      }
      addr = rx.recv(), if !drained && jobs.len() < 15 => match addr {
        Some(addr) => {
          attempts += 1;
          jobs.spawn(candidate(addr, hash, budget.clone(), best.clone()));
        }
        None => drained = true,
      },
      result = jobs.join_next(), if !jobs.is_empty() => match result {
        Some(Ok(Ok(data))) => break Ok(data),
        Some(Ok(Err(err))) => last = err,
        Some(Err(err)) => last = err.to_string(),
        None => {}
      },
      _ = tick.tick(), if terminal => {
        let elapsed = start.elapsed().as_secs();
        if elapsed > 0 {
          eprint!("\r{elapsed}s · {attempts} attempts · {} active · {} best pieces   ",
            jobs.len(), best.load(Ordering::Relaxed));
          let _ = std::io::stderr().flush();
        }
      }
    }
    if drained && jobs.is_empty() {
      break Err(last);
    }
  };
  drop(discovery);
  jobs.shutdown().await;
  if terminal && start.elapsed().as_secs() > 0 {
    eprintln!()
  }
  result
}

#[test]
fn metadata_blocks() {
  let mut c = Candidate::new(BLOCK + 1);
  c.next = 2;
  assert!(c.accept(2, BLOCK + 1, &[1]).is_err());
  assert!(c.accept(1, BLOCK + 1, &[1, 2]).is_err());
  assert!(c.accept(1, BLOCK + 1, &[9]).unwrap());
  assert!(!c.accept(1, BLOCK + 1, &[0]).unwrap());
  assert!(c.accept(0, BLOCK + 1, &[2; BLOCK]).unwrap());
  assert_eq!(c.data[BLOCK], 9);
  let mut d = BencodeDecoder::new(b"de\xff".to_vec());
  assert_eq!(d.parse_prefix().unwrap().1, 2);
  assert!(BencodeDecoder::new(b"de\xff".to_vec()).parse().is_err());
}
