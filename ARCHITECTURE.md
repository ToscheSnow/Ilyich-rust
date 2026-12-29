# Ilyich architecture

Ilyich runs one BitTorrent v1 download per process. Tokio owns networking and coordination. Blocking workers perform positional file I/O and piece hashing. The two input formats converge before any payload file is opened.

```sh
cargo build
./target/debug/ilyich ./example.torrent ./downloads
./target/debug/ilyich 'magnet:?xt=urn:btih:YOUR_HASH&tr=https%3A%2F%2Ftracker.example%2Fannounce' ./downloads
```

Supply a destination for both forms. Quote magnets to keep the shell from interpreting ampersands. The second command illustrates syntax and requires a real hash and tracker.

## Data flow

```mermaid
flowchart TD
  CLI[main.rs] -->|file| Raw[Metainfo bytes]
  CLI -->|magnet| Parse[magnet/parse.rs]
  Parse --> Cache{Verified local info?}
  Cache -->|miss| Discovery[Temporary HTTP and UDP discovery]
  Discovery --> Exchange[BEP 10 and BEP 9 sessions]
  Exchange --> Verify[SHA-1 and layout validation]
  Verify --> Save[Best effort cache write]
  Save --> Wrap[Wrap original info with current trackers]
  Cache -->|hit| Wrap
  Wrap --> Raw
  Raw --> Torrent["Torrent::new"]
  Torrent --> Storage[StorageManager and FileWorker]
  Torrent --> PM[PieceManager]
  Torrent --> Trackers[HttpTracker and UdpTracker]
  Trackers --> Manager[PeerManager]
  Manager --> Peer[Peer sessions]
  Peer -->|public PEX| Manager
  Peer -->|availability and choke events| Recon[Recon]
  Recon --> Scheduler
  Scheduler -->|block requests| Peer
  Peer -->|received blocks| PM
  PM --> Validator[PieceValidator]
  Validator -->|SHA-1 result| PM
  PM -->|read or write| Storage
  Storage -->|bytes or write result| PM
  PM -->|Exists, Missing, PieceComplete, PieceFail| Recon
  Recon --> Stats
  Stats -->|watch snapshots| Dashboard[Axum and WebSocket dashboard]
```

## Input and trust boundaries

- **File input** reads a metainfo document directly. The decoder records the original byte range of the top-level info dictionary. Hashing that range avoids changing torrent identity through serialization.
- **Magnet input** accepts a 40-character hexadecimal or 32-character Base32 v1 BTIH. Equivalent topics can repeat. Conflicting hashes fail. Query decoding happens once. The display name is untrusted and never becomes a path.
- **Trackers** come from the current input. A magnet can parse without trackers, but resolving it requires at least one supported HTTP, HTTPS or UDP tracker. The client has no DHT or inbound listener. A cache hit still needs a source for ordinary file peers.
- **Metadata** must have one layout, a positive piece length up to 64 MiB, a nonzero checked total, and exactly 20 hash bytes per expected piece. Reject malformed paths, conflicting file/directory names and reserved cache names. The bencode decoder checks sorted dictionary keys and limits depth to 32 and values to 500,000. Only the BEP 9 header parser accepts a binary suffix.
- **Privacy** is unknown until the info dictionary is verified and parsed. An absent private flag or integer zero maps to public. Integer one is private. Other values disable PEX. Temporary sessions only advertise metadata. A tracker URL supplied in a magnet is outside the info hash, so only use trusted trackers, especially for private content.

## Metadata acquisition

On a miss, `magnet/discovery.rs` runs a temporary round of announces. It shares the HTTP request builder, error decoder, UDP packets and compact endpoint parsing with the ordinary client. It uses the existing peer ID, port 9090, zero transfer counters and one byte left. The temporary round has a 60-second ceiling and can finish earlier when trackers have responded. Closing the producer leaves buffered endpoints available to consumers.

| Resource | Limit |
|---|---|
| Tracker jobs and timeout | 16 jobs, 15 seconds per tracker |
| Unique addresses and queue | 4,096 seen, 500 buffered |
| Candidate connections | 15 |
| Handshake and progress | 10 seconds each |
| Peer frame | 1 MiB |
| Metadata | 16 MiB per candidate, 64 MiB shared assembly permits |
| Metadata request window | Four 16 KiB blocks per connection |

Each candidate opens a TCP connection, validates the 68-byte handshake and extension bit, then exchanges message 20 with sub-ID 0. Local inbound IDs are 1 for metadata and 2 for PEX. Outgoing messages use the ID provided by that connection. Additive updates preserve unrelated mappings. Zero disables a mapping.

Each metadata candidate has its own data buffer and receipt bitmap. The decoder separates the bencoded header from the raw block. Blocks can arrive out of order. Only newly accepted data resets the progress timeout. An incoming request receives a reject before verification. The first complete candidate with the requested SHA-1 wins. The coordinator cancels the other jobs, validates the layout and wraps the original dictionary with the current announce and announce-list. It checks the embedded hash again before returning.

## Portable metadata cache

```text
downloads/
  .ilyich-0123456789abcdef0123456789abcdef01234567.info
  example.iso
```

The filename uses the lowercase 40-digit BTIH. The file contains exactly the bencoded info dictionary, including filenames, lengths, piece hashes and any private flag. It contains no outer tracker list, peer list, transfer progress or payload. No home-directory cache is accessed.

Every read checks file type, size, SHA-1 and metadata shape. Corruption triggers a fresh fetch. A new unique sibling is opened exclusively, with mode 0600 on Unix, written, synced and renamed. A cache write failure warns and the verified download continues. Symlink cache entries and multiply linked Unix cache files are rejected. The cache name is reserved for Ilyich, so an existing regular file at that exact path is treated as replaceable cache data.

Moving a folder including its hidden files carries the cache. Different destinations have independent caches. Removing the cache only forces metadata acquisition on the next magnet run. Payload resume always checks actual file bytes. A direct torrent input bypasses this cache.

## Session ownership and channels

| Owner | Responsibilities and messages |
|---|---|
| `Torrent` | Constructs the managers, starts the workers, watches verified bytes and handles Ctrl-C. |
| `Recon<TorrentEvent>` | Routes typed lifecycle, availability, block and piece events to the subscribers in `event/get_event_receivers.rs`. Existing subscriptions are unbounded. |
| `HttpTracker`, `UdpTracker` | Send ordinary tracker results to the peer manager. The UDP reducer tracks transactions, connection IDs and retry timers. The ordinary UDP socket is IPv4. |
| `PeerManager` | Owns connecting and established peers, the local bitfield, PEX admission and the established endpoint set. Tracker and PEX candidates share the TCP dial path. |
| `Peer` | Owns split TCP I/O, a bounded command channel, bounded frame queues, wire state, request records and negotiated extension IDs. |
| `Scheduler` | Owns availability counts, request ownership, slot usage, cooldowns, pending offsets and per-peer depth. |
| `PieceManager` | Receives blocks, validation results and storage results over a bounded channel. Coordinates resume, assembly, write retry, upload reads and the memory cache. |
| `PieceValidator`, `StorageManager` | Dispatch blocking jobs through Tokio join sets. Their existing input queues are unbounded. |
| `Stats` | Reduces events into a watch snapshot for trackers and the original browser dashboard. |
| `Workers` | Retains child task handles, aborts outstanding tasks on drop and joins active top-level workers on shutdown. Already running blocking I/O may finish before runtime exit. |

## Resume, selection and completion

Single files use `<destination>/<info.name>`. Multi-file entries use `<destination>/<path components>` directly. FileWorker preserves existing contents, initializes new files, and maps piece ranges across file boundaries. It checks existing components for symlinks under the selected directory. Use a trusted destination because separate path checks and opens cannot prevent all concurrent filesystem substitutions.

1. PieceManager starts up to four disk checks at a time, scaled down for large pieces. The validator compares each read with its expected SHA-1. Existing verified pieces emit **Exists**. Missing or invalid pieces emit **Missing** so the scheduler can start them while other checks continue.
2. The scheduler counts each connected peer once per piece, including choked peers. Replaced bitfields update counts, duplicate HAVEs do nothing, and disconnect or ban removes the counted snapshot once. A connection's command channel distinguishes reconnects at the same address.
3. A requesting peer gets eligible pending offsets first. A new slot opens only for an eligible checked piece held by that peer. A linear scan chooses the smallest replication count and rotates the starting index to break ties. The normal block path does not sort pieces or rescan every peer.
4. Adaptive depth ranges from 10 to 1,000 requests. The scheduler sweeps every 200 ms, recovers requests after seven seconds, and releases ownership on choke or disconnect. The scheduler targets 64 MiB of active pieces with one to 4,096 slots. Each slot stays occupied through validation and writing.
5. PieceManager assembles distinct valid blocks. A failed SHA-1 triggers retry with cooldown. Successful verification queues a write. **PieceComplete** follows the successful disk write. Existing and newly written pieces count toward completion. A permanent write failure stops the piece worker and surfaces an error.
6. Stats publishes a final verified-byte snapshot. The coordinator prints elapsed time and stops its workers without calling process exit. The dashboard uses the same HTML and WebSocket payload as before.

## Memory and throughput

- Peer readers start at 4 KiB. Each queues up to 16 received frames. The wire parser slices shared buffers. Stats and scheduling receive only a block index, offset and length. The 512-entry piece manager channel carries the actual blocks and worker results.
- A multi-block piece has a single assembly buffer and one receipt bit per block. Sequential data appends directly. Out-of-order arrivals fill their destination range. Only a first receipt decrements the remaining count. The completed buffer moves into validation without another full-piece copy. Single-block pieces bypass assembly.
- The upload LRU targets 16 MiB, with at least one piece and at most 256 entries. Resume checks and upload reads have separate concurrency limits based on the same target. At most 16 distinct upload reads and 256 waiting requests per piece are retained. Excess requests can be dropped under load.
- FileWorker uses binary search on ordered file offsets and visits only the overlapping range for each read or write. Each file owns its handle. Metadata decoding uses shared byte slices. Small piece hash tables are detached from large metainfo documents so the original file list can be released.
- These budgets control individual sources of memory pressure. Large pieces, queued buffers, blocking workers, allocator retention and sockets can push total resident memory above their sum. The limits can reduce parallelism in large swarms.

## Peer exchange

Only verified public sessions advertise and process ut_pex. Inbound compact IPv4 entries are six bytes and IPv6 entries are 18 bytes, with big-endian ports. Optional flag lengths must match. Parsing and dialing are separate. IPv4-mapped addresses are normalized. The manager checks the origin connection, active and pending dials, bans, address suitability and the failure cooldown. Handshakes reject the local peer ID.

The PEX channel holds 500 candidates. At most 15 PEX dials proceed simultaneously. A failed dial cools down for 60 seconds. Ordinary tracker and PEX connections share a limit of 32 simultaneous dials and 128 combined established and connecting peers. The manager buffers up to 1,024 distinct tracker endpoints. Peers with no incoming bytes for 180 seconds disconnect.

Each recipient retains its own view of established eligible endpoints. The sender computes set differences, excludes the recipient, and queues changes using the remote ID. A batch contains up to 50 additions and 50 drops across both families, including the first batch. Overflow remains for the next interval. Empty updates are skipped. Disabling clears the view and preserves the 60-second rate limit.

```sh
ILYICH_PEX_DEBUG=1 cargo test receive_only_pex -- --nocapture
cargo test outgoing_pex
```

The loopback test allows one exact test endpoint through admission. The production build has no such exception. **Discovered** means an address reached admission. **Accepted** means a dial started. **Handshaken** means that dial passed the protocol and info-hash checks. **Sent update** means the frame entered the socket writer queue. These diagnostics can expose peer addresses. They do not prove that a remote client consumed a message.

## Checking a public Ubuntu ISO on Linux

Use a clean directory with sufficient disk space. The [official Ubuntu 24.04 release index](https://releases.ubuntu.com/24.04/) publishes torrent files, checksums and signed checksums. The following selects the latest server ISO named in the current checksum list.

```sh
set -eu
cargo build
client="$PWD/target/debug/ilyich"
work=$(mktemp -d)
cd "$work"
base=https://releases.ubuntu.com/24.04
curl -fsSLO "$base/SHA256SUMS"
iso=$(awk '{sub(/^\*/, "", $2); print $2}' SHA256SUMS |
  grep -E '^ubuntu-24\.04(\.[0-9]+)?-live-server-amd64\.iso$' |
  sort -V | tail -1)
test -n "$iso"
curl -fsSLO "$base/$iso.torrent"
"$client" "$iso.torrent" ./downloads
awk -v f="$iso" '$2 == "*"f || $2 == f' SHA256SUMS > selected.sha256
(cd downloads && sha256sum -c ../selected.sha256)
"$client" "$iso.torrent" ./downloads
```

The first run should complete and the checksum should print OK. The second run should recover verified pieces from disk. For publisher authentication verify the signed checksum file using [Ubuntu's official verification instructions](https://ubuntu.com/tutorials/how-to-verify-ubuntu). A checksum comparison alone assumes the downloaded checksum list is trustworthy.

**Verified bytes** counts successful resume hashes and completed writes. **Session bytes** counts received blocks and can include data from failed pieces. **Bytes in progress** can include unverified bytes. A connection count proves successful connections, not payload delivery. Only an independent whole-file checksum establishes agreement with the published ISO digest.

## Protocol references

[Metainfo and wire protocol, BEP 3](https://www.bittorrent.org/beps/bep_0003.html) · [Metadata, BEP 9](https://www.bittorrent.org/beps/bep_0009.html) · [Extension negotiation, BEP 10](https://www.bittorrent.org/beps/bep_0010.html) · [PEX, BEP 11](https://www.bittorrent.org/beps/bep_0011.html) · [UDP tracker, BEP 15](https://www.bittorrent.org/beps/bep_0015.html) · [Private torrents, BEP 27](https://www.bittorrent.org/beps/bep_0027.html)
