# gpa-lite POC (Rust)

Tiny JSON-RPC node that serves only:

- `getProgramAccounts`
- `getHealth`
- `getSlot`

It does **not** use a public JSON-RPC API as the account-data source.

## Snapshot path

The `snapshot` command first asks a gossip entrypoint for the cluster shred version
via the IP echo server, joins gossip as a spy node with that shred version, reads
CRDS contact info and snapshot hashes, then downloads the snapshot file from a
gossip-discovered validator peer. The peer serves the file at `/snapshot.tar.bz2`,
which redirects to its latest `.tar.zst` snapshot. The POC streams and decompresses
that file once, scans only `accounts/<slot>.<id>` AppendVec records, and keeps only
accounts owned by the requested program.

No public snapshot URL is used. No `getProgramAccounts` call is used to build the
store.

## VM path

`/home/azureuser/gpa-lite`

## Build on VM

```bash
cd ~/gpa-lite
source ~/.cargo/env
CARGO_BUILD_JOBS=1 CARGO_TARGET_DIR=/home/azureuser/gossip-test/target cargo build --release
cp /home/azureuser/gossip-test/target/release/gpa-lite target/release/gpa-lite
```

## 1. Confirm gossip discovery

```bash
./target/release/gpa-lite gossip --bind-ip 172.16.0.4 --seconds 60
```

## 2. Short snapshot probe

This runs for at most 60 seconds and shows whether PumpSwap accounts are being
matched from the streamed snapshot:

```bash
./target/release/gpa-lite snapshot \
  --bind-ip 172.16.0.4 \
  --max-seconds 60 \
  --max-accounts 20 \
  --out probe-store.json
```

Useful filters:

```text
--program PUBKEY          program owner to keep (default PumpSwap)
--data-size N             only keep accounts with this data length
--memcmp BASE58           only keep accounts whose data starts with these bytes
--memcmp-offset N         offset for --memcmp (default 0)
--max-accounts N          stop after N unique accounts (0 = unlimited)
--max-seconds N           stop after N seconds (0 = unlimited)
--max-bytes N             stop after N compressed bytes (0 = unlimited)
--progress-secs N         progress print interval (default 10)
--bind-ip IP              local IP for gossip socket / IP echo (Azure private IP)
--wait SECS               time to wait for gossip peers before probing
--min-snapshot-peers N    minimum snapshot-advertising peers before probing (default 20)
--max-peers N             maximum gossip snapshot peers to probe
--out PATH                final JSON store (default store.json)
--jsonl PATH              intermediate append-only file (default <out>.jsonl)
```

To inspect only the gossip snapshot peers first:

```bash
./target/release/gpa-lite snapshot-peers \
  --bind-ip 172.16.0.4 \
  --min-snapshot-peers 20 \
  --wait 60
```

To narrow the stream to the common PumpSwap pool size:

```bash
./target/release/gpa-lite snapshot \
  --bind-ip 172.16.0.4 \
  --data-size 137 \
  --max-accounts 20 \
  --max-seconds 60 \
  --out probe-store.json
```

`--memcmp <BASE58>` and `--memcmp-offset N` can be added for a byte-prefix match.

## 3. Full bounded extraction

Remove `--max-seconds` when you want the full snapshot stream:

```bash
./target/release/gpa-lite snapshot \
  --bind-ip 172.16.0.4 \
  --program pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA \
  --max-accounts 10000 \
  --out store.json
```

Matches are appended to `store.jsonl` first, then finalized into `store.json`.
The final store keeps the last seen row for each pubkey.

## 4. Serve locally

Use `probe-store.json` for the quick demo, or `store.json` after a larger extraction:

```bash
./target/release/gpa-lite serve --store probe-store.json --port 8899
curl http://127.0.0.1:8899/health
curl http://127.0.0.1:8899 \
  -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":2,"method":"getProgramAccounts","params":["pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA",{"encoding":"base64","filters":[{"dataSize":137}]}]}'
```

Expected quick-demo shape:

```json
{"status":"ok","program":"pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA","accounts":20,"slot":476088069}
```

```json
{"jsonrpc":"2.0","id":2,"result":[ ... 19 accounts ... ]}
```

## Network

The VM must allow outbound UDP to the configured gossip entrypoints and inbound
UDP on its advertised gossip port (default `8000`) so peers can reply to gossip
pulls. Snapshot download itself is plain HTTP from the gossip-discovered peer RPC
address.
