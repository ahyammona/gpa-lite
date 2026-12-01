use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use solana_gossip::{
    cluster_info::ClusterInfo, contact_info::ContactInfo, gossip_service::GossipService,
};
use solana_keypair::Keypair;
use solana_net_utils::{get_cluster_shred_version_with_binding, SocketAddrSpace};
use solana_signer::Signer;
use std::{
    cmp::Reverse,
    collections::{HashMap, VecDeque},
    env, fs,
    fs::File,
    io::{self, BufWriter, Read, Write},
    net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream, ToSocketAddrs, UdpSocket},
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc, Arc, Mutex, RwLock,
    },
    thread,
    time::{Duration, Instant, SystemTime},
};

const PUMP: &str = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA";
const DEFAULT_ENTRYPOINT: &str = "entrypoint.mainnet-beta.solana.com:8001,entrypoint2.mainnet-beta.solana.com:8001,entrypoint3.mainnet-beta.solana.com:8001,entrypoint4.mainnet-beta.solana.com:8001,entrypoint5.mainnet-beta.solana.com:8001";
const DEFAULT_MEMCMP: &str = "2V"; // base58 of the first byte of a PumpSwap Pool account
const SNAPSHOT_PATH: &str = "/snapshot.tar.bz2";
const STORE_META_OVERHEAD: usize = 136;
const MAX_ACCOUNT_DATA: usize = 10 * 1024 * 1024; // MAX_PERMITTED_DATA_LENGTH
const B58: &[u8; 58] = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";

#[derive(Clone, Serialize, Deserialize)]
struct StoredAccount {
    lamports: u64,
    owner: String,
    executable: bool,
    rent_epoch: u64,
    data_b64: String,
}

#[derive(Clone, Serialize, Deserialize)]
struct StoreFile {
    program: String,
    slot: u64,
    accounts: HashMap<String, StoredAccount>,
}

#[derive(Clone, Serialize, Deserialize)]
struct JsonlAccount {
    pubkey: String,
    account: StoredAccount,
}

struct SnapshotFilter {
    owner: [u8; 32],
    data_size: Option<usize>,
    memcmp: Option<(usize, Vec<u8>)>,
}

struct SnapshotLimits {
    max_accounts: usize,
    max_seconds: u64,
    max_bytes: u64,
    progress_secs: u64,
}

#[derive(Default)]
struct SnapshotStats {
    appendvecs: u64,
    scanned: u64,
    matched: u64,
    slot: u64,
    sizes: HashMap<usize, u64>,
}

enum ScanFlow {
    Continue,
    EndOfAccounts,
    LimitReached,
}

struct CountingReader<R> {
    inner: R,
    bytes: Arc<AtomicU64>,
}

impl<R: Read> Read for CountingReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.bytes.fetch_add(n as u64, Ordering::Relaxed);
        Ok(n)
    }
}

impl Default for StoreFile {
    fn default() -> Self {
        Self {
            program: String::new(),
            slot: 0,
            accounts: HashMap::new(),
        }
    }
}

struct Store {
    path: PathBuf,
    mtime: Option<SystemTime>,
    data: StoreFile,
}

impl Store {
    fn new(path: PathBuf) -> Self {
        let mut s = Self {
            path,
            mtime: None,
            data: StoreFile::default(),
        };
        s.reload_if_changed();
        s
    }

    fn reload_if_changed(&mut self) {
        let mtime = fs::metadata(&self.path)
            .ok()
            .and_then(|m| m.modified().ok());
        if mtime == self.mtime {
            return;
        }
        if let Ok(raw) = fs::read_to_string(&self.path) {
            if let Ok(data) = serde_json::from_str::<StoreFile>(&raw) {
                self.data = data;
                self.mtime = mtime;
            }
        }
    }
}

fn b58_decode(s: &str) -> Result<Vec<u8>, String> {
    let mut n: Vec<u8> = vec![0];
    for c in s.bytes() {
        let v = B58
            .iter()
            .position(|&x| x == c)
            .ok_or_else(|| "bad base58 char".to_string())? as u32;
        let mut carry = v;
        for d in n.iter_mut().rev() {
            let x = (*d as u32) * 58 + carry;
            *d = (x & 0xff) as u8;
            carry = x >> 8;
        }
        while carry > 0 {
            n.insert(0, (carry & 0xff) as u8);
            carry >>= 8;
        }
    }
    while n.len() > 1 && n[0] == 0 {
        n.remove(0);
    }
    if n.len() == 1 && n[0] == 0 {
        n.clear();
    }
    let zeros = s.bytes().take_while(|&c| c == b'1').count();
    let mut out = vec![0u8; zeros];
    out.extend_from_slice(&n);
    Ok(out)
}

fn b58_encode(bytes: &[u8]) -> String {
    let zeros = bytes.iter().take_while(|&&b| b == 0).count();
    let mut n = bytes.to_vec();
    while n.len() > 1 && n[0] == 0 {
        n.remove(0);
    }
    let mut out: Vec<u8> = Vec::new();
    while !(n.len() == 1 && n[0] == 0) {
        let mut rem = 0u32;
        for d in n.iter_mut() {
            let x = rem * 256 + (*d as u32);
            *d = (x / 58) as u8;
            rem = x % 58;
        }
        out.push(B58[rem as usize]);
        while n.len() > 1 && n[0] == 0 {
            n.remove(0);
        }
    }
    out.reverse();
    let mut result = vec![b'1'; zeros];
    result.extend_from_slice(&out);
    String::from_utf8(result).unwrap()
}

fn agent() -> ureq::Agent {
    ureq::AgentBuilder::new()
        .timeout(Duration::from_secs(10))
        .build()
}

// Snapshot discovery probes many peers; keep dead peers from blocking the run.
fn probe_agent() -> ureq::Agent {
    ureq::AgentBuilder::new()
        .timeout_connect(Duration::from_secs(5))
        .timeout_read(Duration::from_secs(8))
        .build()
}

// Snapshots are 100+ GiB streams. There is deliberately no overall timeout.
fn snapshot_agent() -> ureq::Agent {
    ureq::AgentBuilder::new()
        .timeout_connect(Duration::from_secs(30))
        .timeout_read(Duration::from_secs(120))
        .build()
}

fn rpc_agent(a: &ureq::Agent, url: &str, method: &str, params: Value) -> Result<Value, String> {
    let body = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
    let resp: Value = a
        .post(url)
        .set("Content-Type", "application/json")
        .send_json(body)
        .map_err(|e| e.to_string())?
        .into_json()
        .map_err(|e| e.to_string())?;
    if let Some(e) = resp.get("error") {
        return Err(e.to_string());
    }
    Ok(resp.get("result").cloned().unwrap_or(Value::Null))
}

fn flag(args: &[String], name: &str, default: &str) -> String {
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1))
        .cloned()
        .unwrap_or_else(|| default.to_string())
}

fn flag_opt(args: &[String], name: &str) -> Option<String> {
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1))
        .cloned()
}

fn public_ip(override_ip: &str) -> IpAddr {
    if !override_ip.is_empty() {
        return override_ip.parse().expect("bad --advertise-ip");
    }
    let a = agent();
    let meta: Value = a
        .get("http://169.254.169.254/metadata/instance?api-version=2021-02-01")
        .set("Metadata", "true")
        .call()
        .ok()
        .and_then(|r| r.into_json().ok())
        .unwrap_or(Value::Null);
    let ip = meta["network"]["interface"][0]["ipv4"]["ipAddress"][0]["publicIpAddress"]
        .as_str()
        .filter(|s| !s.is_empty());
    if let Some(ip) = ip {
        if let Ok(addr) = ip.parse() {
            return addr;
        }
    }
    let fallback = a
        .get("https://api.ipify.org")
        .call()
        .ok()
        .and_then(|r| r.into_string().ok())
        .unwrap_or_else(|| "127.0.0.1".to_string());
    fallback
        .trim()
        .parse()
        .unwrap_or(IpAddr::V4(Ipv4Addr::LOCALHOST))
}

fn resolve_entrypoints(raw: &str) -> Vec<SocketAddr> {
    let mut out = Vec::new();
    for host in raw.split(',') {
        match host.trim().to_socket_addrs() {
            Ok(addrs) => {
                if let Some(addr) = addrs.into_iter().next() {
                    println!("  entrypoint {} -> {addr}", host.trim());
                    out.push(addr);
                }
            }
            Err(e) => println!("  entrypoint {} resolve failed: {e}", host.trim()),
        }
    }
    out
}

struct GossipNode {
    cluster_info: Arc<ClusterInfo>,
    exit: Arc<AtomicBool>,
    _service: GossipService,
}

impl GossipNode {
    fn start(args: &[String]) -> Self {
        let advertise_ip = public_ip(&flag(args, "--advertise-ip", ""));
        let bind_ip: IpAddr = flag(args, "--bind-ip", "0.0.0.0")
            .parse()
            .expect("bad --bind-ip");
        let gossip_port: u16 = flag(args, "--gossip-port", "8000").parse().unwrap_or(8000);
        let entrypoints_raw = flag(args, "--entrypoints", DEFAULT_ENTRYPOINT);

        println!("[gossip] joining cluster as a spy node");
        println!("  bind ip: {bind_ip}, advertised ip: {advertise_ip}, gossip port: {gossip_port}");

        let entrypoint_addrs = resolve_entrypoints(&entrypoints_raw);
        if entrypoint_addrs.is_empty() {
            panic!("no gossip entrypoints resolved");
        }

        let mut shred_version = 0;
        for addr in &entrypoint_addrs {
            match get_cluster_shred_version_with_binding(addr, bind_ip) {
                Ok(v) if v != 0 => {
                    println!("  shred version {v} from {addr}");
                    shred_version = v;
                    break;
                }
                Ok(_) => println!("  {addr}: shred version 0, trying next entrypoint"),
                Err(e) => println!("  {addr}: shred version failed: {e}"),
            }
        }
        if shred_version == 0 {
            panic!("no entrypoint returned a usable shred version");
        }

        let keypair = Arc::new(Keypair::new());
        let pubkey = keypair.pubkey();
        println!("  node pubkey: {pubkey}");

        let gossip_socket =
            UdpSocket::bind((bind_ip, gossip_port)).expect("bind gossip socket failed");
        let gossip_addr = SocketAddr::new(advertise_ip, gossip_port);
        let contact_info = ClusterInfo::gossip_contact_info(pubkey, gossip_addr, shred_version);
        let cluster_info = Arc::new(ClusterInfo::new(
            contact_info,
            keypair,
            SocketAddrSpace::Unspecified,
        ));

        let entrypoints = entrypoint_addrs
            .iter()
            .map(ContactInfo::new_gossip_entry_point)
            .collect();
        cluster_info.set_entrypoints(entrypoints);

        let exit = Arc::new(AtomicBool::new(false));
        let service = GossipService::new(
            &cluster_info,
            None,
            Arc::from(vec![gossip_socket]),
            None,
            None,
            true,
            None,
            exit.clone(),
        );
        println!("  gossip service started; pulling CRDS from entrypoints");

        Self {
            cluster_info,
            exit,
            _service: service,
        }
    }

    fn rpc_peers(&self) -> Vec<SocketAddr> {
        let mut seen = std::collections::HashSet::new();
        self.cluster_info
            .rpc_peers()
            .into_iter()
            .filter_map(|ci| ci.rpc())
            .filter(|rpc| seen.insert(*rpc))
            .collect()
    }

    fn snapshot_peers(&self) -> Vec<(SocketAddr, u64)> {
        let mut peers = Vec::new();
        for ci in self.cluster_info.rpc_peers() {
            if let (Some(rpc), Some(hashes)) = (
                ci.rpc(),
                self.cluster_info.get_snapshot_hashes_for_node(ci.pubkey()),
            ) {
                peers.push((rpc, hashes.full.0));
            }
        }
        peers.sort_by_key(|(_, slot)| Reverse(*slot));
        peers
    }

    fn peer_count(&self) -> usize {
        self.cluster_info.all_peers().len()
    }

    fn stop(&self) {
        self.exit.store(true, Ordering::Relaxed);
    }
}

fn wait_for_peers(node: &GossipNode, min_peers: usize, timeout_secs: u64) {
    let started = Instant::now();
    loop {
        let peers = node.peer_count();
        let rpcs = node.rpc_peers().len();
        println!("[gossip] CRDS peers={peers} rpc_capable={rpcs}");
        if peers >= min_peers && rpcs > 0 {
            break;
        }
        if started.elapsed() >= Duration::from_secs(timeout_secs) {
            println!("[gossip] timeout reached; continuing with what we found");
            break;
        }
        thread::sleep(Duration::from_secs(3));
    }
}

fn wait_for_snapshot_peers(node: &GossipNode, min_snapshot_peers: usize, timeout_secs: u64) {
    let started = Instant::now();
    loop {
        let peers = node.peer_count();
        let snapshots = node.snapshot_peers().len();
        println!("[gossip] CRDS peers={peers} snapshot_peers={snapshots}");
        if snapshots >= min_snapshot_peers {
            break;
        }
        if started.elapsed() >= Duration::from_secs(timeout_secs) {
            println!("[gossip] timeout reached; continuing with what we found");
            break;
        }
        thread::sleep(Duration::from_secs(3));
    }
}

fn probe_peers(node: &GossipNode, max: usize) -> Vec<String> {
    let a = agent();
    let mut healthy = Vec::new();
    println!("[discover] probing RPC endpoints learned from gossip");
    for rpc in node.rpc_peers().into_iter().take(max) {
        let url = format!("http://{rpc}");
        match rpc_agent(&a, &url, "getHealth", json!([])) {
            Ok(v) => {
                println!("  {rpc}: getHealth={v}");
                healthy.push(url);
            }
            Err(e) => println!(
                "  {rpc}: unavailable ({})",
                e.chars().take(80).collect::<String>()
            ),
        }
        if healthy.len() >= 8 {
            break;
        }
    }
    healthy
}

fn search_pubkeys(
    urls: &[String],
    program: &str,
    data_size: usize,
    memcmp: &str,
    limit: usize,
) -> Option<(String, Vec<String>)> {
    let a = agent();
    let params = json!([program, {
        "encoding": "base64",
        "dataSlice": {"offset": 0, "length": 1},
        "filters": [
            {"dataSize": data_size},
            {"memcmp": {"offset": 0, "bytes": memcmp}}
        ],
        "commitment": "finalized"
    }]);

    for url in urls {
        println!("[search] {url} getProgramAccounts dataSize={data_size} memcmp[0]={memcmp}");
        match rpc_agent(&a, url, "getProgramAccounts", params.clone()) {
            Ok(rows) => {
                let empty = Vec::new();
                let arr = rows.as_array().unwrap_or(&empty);
                let keys: Vec<String> = arr
                    .iter()
                    .filter_map(|r| r.get("pubkey").and_then(Value::as_str).map(str::to_string))
                    .take(limit)
                    .collect();
                println!("  matched {} accounts; taking {}", arr.len(), keys.len());
                if !keys.is_empty() {
                    return Some((url.clone(), keys));
                }
            }
            Err(e) => println!("  failed: {}", e.chars().take(120).collect::<String>()),
        }
    }
    None
}

fn fetch_store(url: &str, program: &str, pubkeys: &[String], out: &PathBuf) {
    let a = agent();
    let mut accounts = HashMap::new();
    for (i, pk) in pubkeys.iter().enumerate() {
        let res = rpc_agent(
            &a,
            url,
            "getAccountInfo",
            json!([pk, {"encoding": "base64", "commitment": "finalized"}]),
        )
        .expect("getAccountInfo failed");
        let row = res.get("value").cloned().unwrap_or(Value::Null);
        if row.is_null() {
            println!("[fetch] {}/{} {} missing", i + 1, pubkeys.len(), pk);
            continue;
        }
        let data_b64 = row["data"][0].as_str().unwrap_or("").to_string();
        accounts.insert(
            pk.clone(),
            StoredAccount {
                lamports: row["lamports"].as_u64().unwrap_or(0),
                owner: row["owner"].as_str().unwrap_or("").to_string(),
                executable: row["executable"].as_bool().unwrap_or(false),
                rent_epoch: row["rentEpoch"].as_u64().unwrap_or(u64::MAX),
                data_b64,
            },
        );
        println!("[fetch] {}/{} {}", i + 1, pubkeys.len(), pk);
    }
    let slot = rpc_agent(&a, url, "getSlot", json!([{"commitment": "finalized"}]))
        .ok()
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    let store = StoreFile {
        program: program.to_string(),
        slot,
        accounts,
    };
    let n = store.accounts.len();
    fs::write(out, serde_json::to_string(&store).unwrap()).expect("write store failed");
    println!("wrote {:?}: {} accounts, slot {}", out, n, slot);
}

fn cmd_gossip(args: &[String]) {
    let node = GossipNode::start(args);
    let secs: u64 = flag(args, "--seconds", "60").parse().unwrap_or(60);
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(secs) {
        let rpcs = node.rpc_peers();
        println!(
            "[gossip] peers={} rpc_capable={} sample={:?}",
            node.peer_count(),
            rpcs.len(),
            rpcs.iter().take(5).collect::<Vec<_>>()
        );
        thread::sleep(Duration::from_secs(5));
    }
    node.stop();
}

fn cmd_fetch(args: &[String]) {
    let node = GossipNode::start(args);
    let min_peers: usize = flag(args, "--min-peers", "20").parse().unwrap_or(20);
    let wait_secs: u64 = flag(args, "--wait", "60").parse().unwrap_or(60);
    wait_for_peers(&node, min_peers, wait_secs);

    let urls = probe_peers(&node, 40);
    if urls.is_empty() {
        node.stop();
        panic!("no gossip-discovered RPC peer answered getHealth");
    }

    let program = flag(args, "--program", PUMP);
    let limit: usize = flag(args, "--limit", "20").parse().unwrap_or(20);
    let data_size: usize = flag(args, "--data-size", "137").parse().unwrap_or(137);
    let memcmp = flag(args, "--memcmp", DEFAULT_MEMCMP);
    let out = PathBuf::from(flag(args, "--out", "store.json"));

    let Some((url, keys)) = search_pubkeys(&urls, &program, data_size, &memcmp, limit) else {
        node.stop();
        panic!("no peer returned matching accounts");
    };
    println!("[fetch] using gossip-discovered peer {url}");
    fetch_store(&url, &program, &keys, &out);
    node.stop();
}

fn is_zst_url(url: &str) -> bool {
    url.split('?').next().unwrap_or("").ends_with(".tar.zst")
}

fn skip_exact<R: Read>(reader: &mut R, mut n: u64) -> io::Result<()> {
    let mut sink = io::sink();
    while n > 0 {
        let chunk = n.min(8 * 1024 * 1024);
        let copied = io::copy(&mut (&mut *reader).take(chunk), &mut sink)?;
        if copied == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "short appendvec record",
            ));
        }
        n -= copied;
    }
    Ok(())
}

fn parse_snapshot_filter(args: &[String]) -> SnapshotFilter {
    let program = flag(args, "--program", PUMP);
    let owner_vec = b58_decode(&program).expect("bad --program pubkey");
    let owner: [u8; 32] = owner_vec
        .as_slice()
        .try_into()
        .expect("--program must decode to a 32-byte pubkey");
    let data_size = flag_opt(args, "--data-size")
        .map(|v| v.parse::<usize>().expect("--data-size must be a number"));
    let memcmp = flag_opt(args, "--memcmp").map(|bytes| {
        let needle = b58_decode(&bytes).expect("bad --memcmp base58");
        let offset = flag(args, "--memcmp-offset", "0")
            .parse::<usize>()
            .expect("--memcmp-offset must be a number");
        (offset, needle)
    });
    SnapshotFilter {
        owner,
        data_size,
        memcmp,
    }
}

fn parse_snapshot_limits(args: &[String]) -> SnapshotLimits {
    SnapshotLimits {
        max_accounts: flag(args, "--max-accounts", "0")
            .parse()
            .expect("--max-accounts must be a number"),
        max_seconds: flag(args, "--max-seconds", "0")
            .parse()
            .expect("--max-seconds must be a number"),
        max_bytes: flag(args, "--max-bytes", "0")
            .parse()
            .expect("--max-bytes must be a number"),
        progress_secs: flag(args, "--progress-secs", "10")
            .parse()
            .expect("--progress-secs must be a number"),
    }
}

fn snapshot_limits_reached(
    started: Instant,
    compressed: &AtomicU64,
    limits: &SnapshotLimits,
) -> bool {
    let seconds =
        limits.max_seconds > 0 && started.elapsed() >= Duration::from_secs(limits.max_seconds);
    let bytes = limits.max_bytes > 0 && compressed.load(Ordering::Relaxed) >= limits.max_bytes;
    seconds || bytes
}

fn print_snapshot_progress(
    label: &str,
    started: Instant,
    compressed: &AtomicU64,
    stats: &SnapshotStats,
    seen: usize,
) {
    let bytes = compressed.load(Ordering::Relaxed);
    let gib = bytes as f64 / (1024.0 * 1024.0 * 1024.0);
    println!(
        "[snapshot] {label} elapsed={}s compressed={gib:.2}GiB appendvecs={} scanned={} matched={} unique={seen}",
        started.elapsed().as_secs(),
        stats.appendvecs,
        stats.scanned,
        stats.matched,
    );
}

fn discover_snapshot_peers(node: &GossipNode, max_peers: usize) -> Vec<String> {
    let candidates: Vec<(SocketAddr, u64)> =
        node.snapshot_peers().into_iter().take(max_peers).collect();
    if candidates.is_empty() {
        return Vec::new();
    }
    println!(
        "[snapshot] probing {} gossip snapshot peers in parallel",
        candidates.len()
    );

    let queue = Arc::new(Mutex::new(VecDeque::from(candidates)));
    let agent = Arc::new(probe_agent());
    let (tx, rx) = mpsc::channel::<(u64, String, String)>();
    let workers = queue.lock().unwrap().len().min(24).max(1);
    let mut handles = Vec::new();

    for _ in 0..workers {
        let queue = Arc::clone(&queue);
        let agent = Arc::clone(&agent);
        let tx = tx.clone();
        handles.push(thread::spawn(move || loop {
            let Some((rpc, slot)) = queue.lock().unwrap().pop_front() else {
                break;
            };
            let url = format!("http://{rpc}{SNAPSHOT_PATH}");
            match agent.get(&url).set("Range", "bytes=0-0").call() {
                Ok(resp) => {
                    let status = resp.status();
                    let final_url = resp.get_url().to_string();
                    if (200..300).contains(&status) && is_zst_url(&final_url) {
                        println!("  {rpc}: full slot {slot}, file {final_url}");
                        let _ = tx.send((slot, url, final_url));
                    }
                }
                Err(_) => {}
            }
        }));
    }
    drop(tx);

    let mut found = Vec::new();
    for item in rx {
        found.push(item);
    }
    for handle in handles {
        let _ = handle.join();
    }
    found.sort_by_key(|(slot, _, _)| Reverse(*slot));
    found.into_iter().take(8).map(|(_, url, _)| url).collect()
}

fn scan_appendvec<R: Read, W: Write>(
    reader: &mut R,
    filter: &SnapshotFilter,
    jsonl: &mut W,
    stats: &mut SnapshotStats,
    limits: &SnapshotLimits,
    seen: &mut HashMap<String, ()>,
) -> io::Result<ScanFlow> {
    loop {
        let mut header = [0u8; STORE_META_OVERHEAD];
        match reader.read_exact(&mut header) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(ScanFlow::Continue),
            Err(e) => return Err(e),
        }
        stats.scanned += 1;

        let data_len = u64::from_le_bytes(header[8..16].try_into().unwrap()) as usize;
        let lamports = u64::from_le_bytes(header[48..56].try_into().unwrap());
        let rent_epoch = u64::from_le_bytes(header[56..64].try_into().unwrap());
        let pubkey = &header[16..48];
        let owner = &header[64..96];
        let executable = header[96] != 0;

        if lamports == 0 && pubkey.iter().all(|&b| b == 0) {
            return Ok(ScanFlow::EndOfAccounts);
        }
        if data_len > MAX_ACCOUNT_DATA {
            let stored_size = STORE_META_OVERHEAD + data_len;
            skip_exact(reader, stored_size as u64)?;
            continue;
        }

        let size_ok = filter.data_size.map_or(true, |want| want == data_len);
        let owner_ok = owner == filter.owner.as_slice();
        let stored_size = (STORE_META_OVERHEAD + data_len + 7) & !7;
        let pad = stored_size - STORE_META_OVERHEAD - data_len;
        if !size_ok || !owner_ok {
            skip_exact(reader, (data_len + pad) as u64)?;
            continue;
        }

        let mut data = vec![0u8; data_len];
        reader.read_exact(&mut data)?;
        if pad > 0 {
            skip_exact(reader, pad as u64)?;
        }

        if let Some((offset, needle)) = &filter.memcmp {
            let end = offset.saturating_add(needle.len());
            if data.get(*offset..end) != Some(needle.as_slice()) {
                continue;
            }
        }

        let pubkey = b58_encode(pubkey);
        if limits.max_accounts > 0
            && seen.len() >= limits.max_accounts
            && !seen.contains_key(&pubkey)
        {
            continue;
        }

        let account = StoredAccount {
            lamports,
            owner: String::new(),
            executable,
            rent_epoch,
            data_b64: B64.encode(&data),
        };
        serde_json::to_writer(
            &mut *jsonl,
            &JsonlAccount {
                pubkey: pubkey.clone(),
                account,
            },
        )?;
        jsonl.write_all(b"\n")?;
        seen.insert(pubkey, ());
        stats.matched += 1;
        *stats.sizes.entry(data_len).or_insert(0) += 1;

        if limits.max_accounts > 0 && seen.len() >= limits.max_accounts {
            return Ok(ScanFlow::LimitReached);
        }
    }
}

fn stream_snapshot(
    url: &str,
    final_url_hint: &str,
    filter: &SnapshotFilter,
    program: &str,
    jsonl_path: &PathBuf,
    limits: &SnapshotLimits,
) -> Result<SnapshotStats, String> {
    let _ = fs::remove_file(jsonl_path);
    let mut jsonl = BufWriter::new(
        File::create(jsonl_path).map_err(|e| format!("create {jsonl_path:?}: {e}"))?,
    );

    let response = snapshot_agent()
        .get(url)
        .call()
        .map_err(|e| format!("GET {url}: {e}"))?;
    let status = response.status();
    if !(200..300).contains(&status) {
        return Err(format!("GET {url} returned {status}"));
    }
    let final_url = response.get_url().to_string();
    if !is_zst_url(&final_url) && !is_zst_url(final_url_hint) {
        return Err(format!("peer did not serve a zstd snapshot: {final_url}"));
    }

    println!("[snapshot] streaming from gossip-discovered peer {url}");
    println!("  snapshot file: {final_url}");
    println!("  owner filter: {program}");
    println!("  data_size filter: {:?}", filter.data_size);
    println!("  memcmp filter: {:?}", filter.memcmp);

    let compressed = Arc::new(AtomicU64::new(0));
    let reader = CountingReader {
        inner: response.into_reader(),
        bytes: Arc::clone(&compressed),
    };
    let decoder =
        zstd::stream::Decoder::new(reader).map_err(|e| format!("open zstd stream: {e}"))?;
    let mut archive = tar::Archive::new(decoder);
    let mut entries = archive
        .entries()
        .map_err(|e| format!("open tar entries: {e}"))?;

    let mut stats = SnapshotStats::default();
    let mut seen: HashMap<String, ()> = HashMap::new();
    let started = Instant::now();
    let mut last_print = Instant::now();
    let mut done = false;

    while !done {
        if snapshot_limits_reached(started, &compressed, limits) {
            break;
        }
        let Some(entry) = entries.next() else { break };
        let mut entry = entry.map_err(|e| format!("read tar entry: {e}"))?;
        let path = entry
            .path()
            .map_err(|e| format!("read tar path: {e}"))?
            .to_string_lossy()
            .into_owned();
        let path = path.strip_prefix("./").unwrap_or(&path);

        if let Some(rest) = path.strip_prefix("snapshots/") {
            if let Ok(slot) = rest.split('/').next().unwrap_or("").parse::<u64>() {
                stats.slot = stats.slot.max(slot);
            }
        }

        if path.starts_with("accounts/") {
            if let Some(name) = path
                .strip_prefix("accounts/")
                .and_then(|v| v.split('.').next())
            {
                if let Ok(slot) = name.parse::<u64>() {
                    stats.slot = stats.slot.max(slot);
                }
            }
            stats.appendvecs += 1;
            if stats.appendvecs == 1 || stats.appendvecs % 20 == 0 {
                println!(
                    "[snapshot] scanning appendvec #{}: {path}",
                    stats.appendvecs
                );
            }
            let flow = scan_appendvec(
                &mut entry, filter, &mut jsonl, &mut stats, limits, &mut seen,
            )
            .map_err(|e| format!("scan {path}: {e}"))?;
            if let ScanFlow::LimitReached = flow {
                done = true;
            }
        }

        if last_print.elapsed() >= Duration::from_secs(limits.progress_secs.max(1)) {
            print_snapshot_progress("progress", started, &compressed, &stats, seen.len());
            last_print = Instant::now();
        }
    }

    jsonl
        .flush()
        .map_err(|e| format!("flush {jsonl_path:?}: {e}"))?;
    print_snapshot_progress("done", started, &compressed, &stats, seen.len());
    let mut top: Vec<(usize, u64)> = stats
        .sizes
        .iter()
        .map(|(&size, &count)| (size, count))
        .collect();
    top.sort_by_key(|&(_, count)| Reverse(count));
    for (size, count) in top.into_iter().take(5) {
        println!("  matched data_len={size} count={count}");
    }
    Ok(stats)
}

fn finalize_store(
    jsonl_path: &PathBuf,
    out: &PathBuf,
    program: &str,
    slot: u64,
) -> Result<usize, String> {
    let raw = fs::read_to_string(jsonl_path).map_err(|e| format!("read {jsonl_path:?}: {e}"))?;
    let mut accounts = HashMap::new();
    for (i, line) in raw.lines().enumerate() {
        if line.trim().is_empty() {
            continue;
        }
        let row: JsonlAccount =
            serde_json::from_str(line).map_err(|e| format!("bad jsonl line {}: {e}", i + 1))?;
        let mut account = row.account;
        if account.owner.is_empty() {
            account.owner = program.to_string();
        }
        accounts.insert(row.pubkey, account);
    }
    let store = StoreFile {
        program: program.to_string(),
        slot,
        accounts,
    };
    let n = store.accounts.len();
    let encoded = serde_json::to_string(&store).map_err(|e| format!("encode store: {e}"))?;
    fs::write(out, encoded).map_err(|e| format!("write {out:?}: {e}"))?;
    Ok(n)
}

fn cmd_snapshot_peers(args: &[String]) {
    let min_snapshot_peers: usize = flag(args, "--min-snapshot-peers", "20")
        .parse()
        .unwrap_or(20);
    let wait_secs: u64 = flag(args, "--wait", "60").parse().unwrap_or(60);
    let node = GossipNode::start(args);
    wait_for_snapshot_peers(&node, min_snapshot_peers, wait_secs);
    let peers = node.snapshot_peers();
    node.stop();
    println!("snapshot peers: {}", peers.len());
    for (rpc, slot) in peers {
        println!("  {rpc} full_slot={slot}");
    }
}

fn cmd_snapshot(args: &[String]) {
    let program = flag(args, "--program", PUMP);
    let filter = parse_snapshot_filter(args);
    let limits = parse_snapshot_limits(args);
    let out = PathBuf::from(flag(args, "--out", "store.json"));
    let jsonl = flag_opt(args, "--jsonl")
        .map(PathBuf::from)
        .unwrap_or_else(|| out.with_extension("jsonl"));
    let min_snapshot_peers: usize = flag(args, "--min-snapshot-peers", "20")
        .parse()
        .unwrap_or(20);
    let wait_secs: u64 = flag(args, "--wait", "60").parse().unwrap_or(60);
    let max_peers: usize = flag(args, "--max-peers", "80").parse().unwrap_or(80);

    let node = GossipNode::start(args);
    wait_for_snapshot_peers(&node, min_snapshot_peers, wait_secs);
    let candidates = discover_snapshot_peers(&node, max_peers);
    node.stop();
    if candidates.is_empty() {
        panic!("no gossip-discovered peer served a zstd snapshot");
    }

    let mut last_error = String::new();
    for (url, hint) in candidates.iter().map(|u| (u.as_str(), "")) {
        match stream_snapshot(url, hint, &filter, &program, &jsonl, &limits) {
            Ok(stats) => match finalize_store(&jsonl, &out, &program, stats.slot) {
                Ok(n) => {
                    println!(
                        "wrote {:?}: {} unique accounts, snapshot slot {}",
                        out, n, stats.slot
                    );
                    return;
                }
                Err(e) => panic!("finalize store failed: {e}"),
            },
            Err(e) => {
                println!("[snapshot] {url} failed: {e}");
                last_error = e;
            }
        }
    }
    panic!("all gossip snapshot peers failed: {last_error}");
}

fn encode_data(data: &[u8], encoding: &str) -> Result<String, (i64, String)> {
    match encoding {
        "base64" => Ok(B64.encode(data)),
        "base58" => Ok(b58_encode(data)),
        other => Err((
            -32602,
            format!("{other} not supported in POC; use base64/base58"),
        )),
    }
}

fn gpa(params: &Value, data: &StoreFile) -> Result<Value, (i64, String)> {
    let program = params
        .get(0)
        .and_then(Value::as_str)
        .ok_or_else(|| (-32602, "program id required".to_string()))?;
    let cfg = params.get(1).cloned().unwrap_or(json!({}));

    if let Some(min) = cfg.get("minContextSlot").and_then(Value::as_u64) {
        if data.slot < min {
            return Err((-32016, "MinContextSlotNotReached".to_string()));
        }
    }
    let encoding = cfg
        .get("encoding")
        .and_then(Value::as_str)
        .unwrap_or("base64");

    enum Filter {
        Size(usize),
        Memcmp(usize, Vec<u8>),
    }
    let mut filters = Vec::new();
    if let Some(list) = cfg.get("filters").and_then(Value::as_array) {
        for f in list {
            if let Some(size) = f.get("dataSize").and_then(Value::as_u64) {
                filters.push(Filter::Size(size as usize));
            } else if let Some(m) = f.get("memcmp") {
                let off = m.get("offset").and_then(Value::as_u64).unwrap_or(0) as usize;
                let bytes = m
                    .get("bytes")
                    .and_then(Value::as_str)
                    .ok_or_else(|| (-32602, "memcmp bytes required".to_string()))?;
                filters.push(Filter::Memcmp(
                    off,
                    b58_decode(bytes).map_err(|e| (-32602, e))?,
                ));
            } else {
                return Err((-32602, "unsupported filter".to_string()));
            }
        }
    }

    if program != data.program {
        return Ok(json!([]));
    }

    let mut out = Vec::new();
    for (pubkey, a) in &data.accounts {
        let raw = B64
            .decode(&a.data_b64)
            .map_err(|e| (-32603, e.to_string()))?;
        let mut keep = true;
        for f in &filters {
            match f {
                Filter::Size(size) if raw.len() != *size => keep = false,
                Filter::Memcmp(off, needle)
                    if raw.get(*off..off.saturating_add(needle.len()))
                        != Some(needle.as_slice()) =>
                {
                    keep = false
                }
                _ => {}
            }
            if !keep {
                break;
            }
        }
        if !keep {
            continue;
        }

        let mut sliced = raw.as_slice();
        if let Some(slice) = cfg.get("dataSlice") {
            let off = slice.get("offset").and_then(Value::as_u64).unwrap_or(0) as usize;
            let len = slice.get("length").and_then(Value::as_u64).unwrap_or(0) as usize;
            sliced = raw.get(off..off.saturating_add(len)).unwrap_or(&[]);
        }
        out.push(json!({
            "pubkey": pubkey,
            "account": {
                "lamports": a.lamports,
                "data": [encode_data(sliced, encoding)?, encoding],
                "owner": a.owner,
                "executable": a.executable,
                "rentEpoch": a.rent_epoch,
                "space": raw.len()
            }
        }));
    }
    Ok(Value::Array(out))
}

fn ok(id: Value, result: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "result": result})
}

fn err(id: Value, code: i64, message: &str) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}})
}

fn handle_rpc(req: &Value, store: &Arc<RwLock<Store>>) -> Value {
    let id = req.get("id").cloned().unwrap_or(Value::Null);
    let method = req.get("method").and_then(Value::as_str).unwrap_or("");
    let params = req.get("params").cloned().unwrap_or(json!([]));
    let data = {
        let mut s = store.write().unwrap();
        s.reload_if_changed();
        s.data.clone()
    };
    match method {
        "getHealth" => ok(id, json!("ok")),
        "getSlot" => ok(id, json!(data.slot)),
        "getProgramAccounts" => match gpa(&params, &data) {
            Ok(v) => ok(id, v),
            Err((c, m)) => err(id, c, &m),
        },
        _ => err(id, -32601, "Method not found"),
    }
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn read_request(stream: &mut TcpStream) -> Option<(String, String)> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    let header_end;
    loop {
        let n = stream.read(&mut tmp).ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = find_subslice(&buf, b"\r\n\r\n") {
            header_end = pos + 4;
            break;
        }
    }
    let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
    let len = head
        .lines()
        .filter_map(|l| l.split_once(':'))
        .find(|(k, _)| k.eq_ignore_ascii_case("content-length"))
        .and_then(|(_, v)| v.trim().parse::<usize>().ok())
        .unwrap_or(0);
    while buf.len() < header_end + len {
        let n = stream.read(&mut tmp).ok()?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
    }
    let end = (header_end + len).min(buf.len());
    let body = String::from_utf8_lossy(&buf[header_end..end]).to_string();
    Some((head, body))
}

fn respond(stream: &mut TcpStream, value: Value, status: &str) {
    let body = value.to_string();
    let resp = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(resp.as_bytes()).ok();
}

fn cmd_serve(args: &[String]) {
    let host = flag(args, "--host", "0.0.0.0");
    let port = flag(args, "--port", "8899");
    let store_path = PathBuf::from(flag(args, "--store", "store.json"));
    let store = Arc::new(RwLock::new(Store::new(store_path)));

    {
        let s = store.read().unwrap();
        println!(
            "listening on {}:{} | program={} accounts={} slot={}",
            host,
            port,
            s.data.program,
            s.data.accounts.len(),
            s.data.slot
        );
    }

    let listener = TcpListener::bind(format!("{host}:{port}")).expect("bind failed");
    for stream in listener.incoming() {
        let Ok(mut stream) = stream else { continue };
        let store = Arc::clone(&store);
        thread::spawn(move || {
            let Some((head, body)) = read_request(&mut stream) else {
                return;
            };
            let first = head.lines().next().unwrap_or("");
            let mut parts = first.split_whitespace();
            let method = parts.next().unwrap_or("");
            let path = parts.next().unwrap_or("/");
            if method == "GET" && path.starts_with("/health") {
                let s = store.read().unwrap();
                respond(
                    &mut stream,
                    json!({"status": "ok", "program": s.data.program, "accounts": s.data.accounts.len(), "slot": s.data.slot}),
                    "200 OK",
                );
                return;
            }
            if method != "POST" {
                respond(&mut stream, json!({"error": "not found"}), "404 Not Found");
                return;
            }
            let req: Value = match serde_json::from_str(&body) {
                Ok(v) => v,
                Err(e) => {
                    respond(
                        &mut stream,
                        err(Value::Null, -32700, &format!("parse error: {e}")),
                        "200 OK",
                    );
                    return;
                }
            };
            let resp = if req.is_array() {
                Value::Array(
                    req.as_array()
                        .unwrap()
                        .iter()
                        .map(|r| handle_rpc(r, &store))
                        .collect(),
                )
            } else {
                handle_rpc(&req, &store)
            };
            respond(&mut stream, resp, "200 OK");
        });
    }
}

fn main() {
    let args: Vec<String> = env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("gossip") => cmd_gossip(&args[2..]),
        Some("fetch") => cmd_fetch(&args[2..]),
        Some("snapshot-peers") => cmd_snapshot_peers(&args[2..]),
        Some("snapshot") => cmd_snapshot(&args[2..]),
        Some("serve") => cmd_serve(&args[2..]),
        _ => println!(
            "usage:\n  gpa-lite gossip [--entrypoints HOST:PORT,...] [--seconds N] [--bind-ip IP] [--advertise-ip IP]\n  gpa-lite fetch  [--limit N] [--data-size N] [--memcmp BASE58] [--out PATH] [--wait SECS]\n  gpa-lite snapshot-peers [--bind-ip IP] [--wait SECS] [--min-snapshot-peers N]\n  gpa-lite snapshot [--program PUBKEY] [--data-size N] [--memcmp BASE58] [--memcmp-offset N] [--max-accounts N] [--max-seconds N] [--max-bytes N] [--out PATH] [--bind-ip IP] [--wait SECS] [--min-snapshot-peers N] [--max-peers N]\n  gpa-lite serve  [--store PATH] [--host IP] [--port N]"
        ),
    }
}
