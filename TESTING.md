# Testing

## Unit tests

```bash
go test ./...
```

Covers the bencode codec.

## Integration tests

Three programs under `cmd/` exercise the system without needing the
real BitTorrent DHT (useful for CI, sandboxes, and pre-deploy
verification):

### 1. `cmd/dhttest` — DHT crawler protocol test

Spins up the crawler on a loopback UDP port and feeds it raw KRPC
`get_peers`, `announce_peer`, and `ping` queries from another local
socket. Verifies infohashes are harvested, KRPC responses are
well-formed, and the explicit peer port from `announce_peer` is
honored (vs. the UDP source port).

```bash
go run ./cmd/dhttest
```

### 2. `cmd/interop` — BEP-9 interop test against anacrolix/torrent

Runs `anacrolix/torrent` (the reference Go BitTorrent implementation)
as a seeder in-process for a synthetic torrent, then asks our
`internal/metadata` package to fetch the metadata over BEP-9 from
that seeder. Verifies the BitTorrent handshake, ut_metadata extension
negotiation, piece reassembly, and SHA-1 of the assembled metadata.

```bash
go run ./cmd/interop
```

### 3. `cmd/pipelinetest` — full pipeline end-to-end

Combines (1) and (2): an anacrolix seeder, our crawler, our metadata
fetcher, our SQLite store, and our FTS5 search, all wired together as
they would be in production. Sends an `announce_peer` referring to the
seeder's infohash and address, then verifies the torrent makes it
through every stage and is searchable by name.

```bash
go run ./cmd/pipelinetest
```

Expected output ends with: `🎉 FULL PIPELINE TEST PASSED`.

## What's NOT covered by these tests

Live public DHT bootstrap. The Sybil "neighbor ID" trick that attracts
query traffic from random peers in the swarm. Real-world peer dial
success rates. Those require an actual public-internet UDP path,
which CI sandboxes typically don't have.
