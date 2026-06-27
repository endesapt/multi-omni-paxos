use clap::{Parser, ValueEnum};
use common::{
    framed_bincode_read, framed_bincode_write, ClientConfig, ClientRequest, ClientResponse,
    Command,
};
use csv::WriterBuilder;
use futures::{SinkExt, StreamExt};
use hdrhistogram::Histogram;
use rand::distributions::{Alphanumeric, Distribution};
use rand::{rngs::StdRng, Rng, SeedableRng};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::time::sleep;

#[derive(Parser, Debug, Clone)]
#[command(author, version, about, long_about = None)]
struct Args {
    /// Path to client JSON config (list of server addresses).
    #[arg(short, long)]
    config: String,

    /// Benchmark mode: closed-loop or open-loop.
    #[arg(short, long, value_enum, default_value = "closed")]
    mode: Mode,

    /// Number of concurrent worker sessions.
    #[arg(short, long, default_value = "1")]
    workers: usize,

    /// Target aggregate request rate in ops/sec (open-loop only).
    #[arg(short, long)]
    target_rate: Option<f64>,

    /// Total benchmark duration in seconds (including warmup).
    #[arg(long, default_value = "60")]
    duration: u64,

    /// Warmup duration in seconds.
    #[arg(long, default_value = "15")]
    warmup: u64,

    /// YCSB-style workload.
    #[arg(long, value_enum, default_value = "a")]
    workload: WorkloadType,

    /// Number of distinct keys.
    #[arg(long, default_value = "1000000")]
    key_count: usize,

    /// Size of generated values in bytes.
    #[arg(long, default_value = "100")]
    value_size: usize,

    /// Prefix for generated keys.
    #[arg(long, default_value = "key")]
    key_prefix: String,

    /// Output directory for results.
    #[arg(short, long, default_value = "results")]
    output: PathBuf,

    /// Protocol name to record in the summary (e.g. multi, omni).
    #[arg(long, default_value = "unknown")]
    protocol: String,

    /// Random seed (optional).
    #[arg(long)]
    seed: Option<u64>,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum Mode {
    Closed,
    Open,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum WorkloadType {
    A,
    B,
}

impl WorkloadType {
    fn write_ratio(&self) -> f64 {
        match self {
            WorkloadType::A => 0.5,
            WorkloadType::B => 0.05,
        }
    }
}

#[derive(Clone, Debug)]
enum OpType {
    Get,
    Put,
    Del,
}

#[derive(Clone, Debug)]
struct Operation {
    op_type: OpType,
    key: String,
    value: Option<String>,
}

struct Workload {
    rng: StdRng,
    zipf: zipf::ZipfDistribution,
    key_prefix: String,
    value_size: usize,
    write_ratio: f64,
}

impl Workload {
    fn new(args: &Args, worker_id: usize, seed: Option<u64>) -> Self {
        let rng = match seed {
            Some(s) => StdRng::seed_from_u64(s.wrapping_add(worker_id as u64)),
            None => StdRng::from_entropy(),
        };
        let zipf = zipf::ZipfDistribution::new(args.key_count, 0.99).unwrap();
        Self {
            rng,
            zipf,
            key_prefix: args.key_prefix.clone(),
            value_size: args.value_size,
            write_ratio: args.workload.write_ratio(),
        }
    }

    fn next(&mut self) -> Operation {
        let key_idx = self.zipf.sample(&mut self.rng);
        let key = format!("{}{}", self.key_prefix, key_idx);
        let is_write = self.rng.gen::<f64>() < self.write_ratio;
        if is_write {
            let value: String = (&mut self.rng)
                .sample_iter(Alphanumeric)
                .take(self.value_size)
                .map(char::from)
                .collect();
            Operation {
                op_type: OpType::Put,
                key,
                value: Some(value),
            }
        } else {
            Operation {
                op_type: OpType::Get,
                key,
                value: None,
            }
        }
    }
}

#[derive(Clone, Debug)]
struct OpRecord {
    start_ns: u64,
    end_ns: u64,
    worker_id: usize,
    command_id: u64,
    op_type: String,
    key: String,
    value: Option<String>,
    result: String,
    error: Option<String>,
}

struct ClientSession {
    reader: common::FramedBincodeRead<ClientResponse, tokio::net::tcp::OwnedReadHalf>,
    writer: common::FramedBincodeWrite<ClientRequest, tokio::net::tcp::OwnedWriteHalf>,
    addr: String,
}

impl ClientSession {
    async fn connect(addr: String) -> anyhow::Result<Self> {
        let stream = TcpStream::connect(&addr).await?;
        stream.set_nodelay(true)?;
        let (read_half, write_half) = stream.into_split();
        let reader = framed_bincode_read::<ClientResponse, _>(read_half);
        let writer = framed_bincode_write::<ClientRequest, _>(write_half);
        Ok(Self {
            reader,
            writer,
            addr,
        })
    }

    async fn call(&mut self, req: ClientRequest) -> anyhow::Result<ClientResponse> {
        self.writer.send(req).await?;
        match self.reader.next().await {
            Some(Ok(resp)) => Ok(resp),
            Some(Err(e)) => Err(anyhow::anyhow!("decode error: {}", e)),
            None => Err(anyhow::anyhow!("connection closed by {}", self.addr)),
        }
    }
}

#[derive(Default)]
struct Counters {
    total: AtomicU64,
    errors: AtomicU64,
    not_leader: AtomicU64,
    timeouts: AtomicU64,
    client_saturated: AtomicU64,
}

struct Stats {
    counters: Counters,
    latencies: Mutex<Histogram<u64>>,
    timeseries: Mutex<Vec<SecondStats>>,
}

impl Stats {
    fn new() -> Self {
        Self {
            counters: Counters::default(),
            latencies: Mutex::new(
                Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3).unwrap(),
            ),
            timeseries: Mutex::new(Vec::new()),
        }
    }

    fn record(
        &self,
        latency_ns: u64,
        success: bool,
        not_leader: bool,
        timeout: bool,
    ) {
        self.counters.total.fetch_add(1, Ordering::Relaxed);
        if !success {
            self.counters.errors.fetch_add(1, Ordering::Relaxed);
        }
        if not_leader {
            self.counters.not_leader.fetch_add(1, Ordering::Relaxed);
        }
        if timeout {
            self.counters.timeouts.fetch_add(1, Ordering::Relaxed);
        }
        if success {
            let mut h = self.latencies.lock().unwrap();
            let _ = h.record(latency_ns);
        }
    }

    fn snapshot_timeseries(&self, second: u64) -> SecondStats {
        let total = self.counters.total.load(Ordering::Relaxed);
        let errors = self.counters.errors.load(Ordering::Relaxed);
        let h = self.latencies.lock().unwrap();
        SecondStats {
            second,
            ops: total,
            errors,
            p50_ns: h.value_at_quantile(0.5),
            p99_ns: h.value_at_quantile(0.99),
        }
    }
}

#[derive(Clone, Debug, serde::Serialize)]
struct SecondStats {
    second: u64,
    ops: u64,
    errors: u64,
    p50_ns: u64,
    p99_ns: u64,
}

#[derive(Clone, Debug, serde::Serialize)]
struct Summary {
    protocol: String,
    mode: String,
    workload: String,
    workers: usize,
    target_rate: Option<f64>,
    duration_sec: u64,
    warmup_sec: u64,
    key_count: usize,
    value_size: usize,
    total_ops: u64,
    errors: u64,
    not_leader_redirects: u64,
    timeouts: u64,
    client_saturated: u64,
    throughput_ops_sec: f64,
    latency_ns: LatencyStats,
}

#[derive(Clone, Copy, Debug, serde::Serialize)]
struct LatencyStats {
    min: u64,
    p50: u64,
    p99: u64,
    p999: u64,
    max: u64,
}

struct WorkerState {
    worker_id: usize,
    servers: Vec<String>,
    current_leader: Option<usize>,
    session: Option<ClientSession>,
    next_command_id: u64,
    baseline: Instant,
}

impl WorkerState {
    fn new(worker_id: usize, servers: Vec<String>, baseline: Instant) -> Self {
        Self {
            worker_id,
            servers,
            current_leader: None,
            session: None,
            next_command_id: 1,
            baseline,
        }
    }

    async fn connect(&mut self) -> anyhow::Result<()> {
        let start = self
            .current_leader
            .unwrap_or(self.worker_id % self.servers.len());
        for offset in 0..self.servers.len() {
            let idx = (start + offset) % self.servers.len();
            let addr = &self.servers[idx];
            match ClientSession::connect(addr.clone()).await {
                Ok(session) => {
                    log::info!("worker {} connected to {}", self.worker_id, addr);
                    self.session = Some(session);
                    return Ok(());
                }
                Err(e) => {
                    log::warn!("worker {} failed to connect {}: {}", self.worker_id, addr, e);
                }
            }
        }
        anyhow::bail!("worker {} could not connect to any server", self.worker_id)
    }

    async fn execute_op(
        &mut self,
        op: &Operation,
        stats: &Stats,
        record_tx: &mpsc::UnboundedSender<OpRecord>,
    ) -> bool {
        let command_id = self.next_command_id;
        self.next_command_id += 1;
        let cmd = match &op.op_type {
            OpType::Get => Command::get(op.key.clone()),
            OpType::Put => Command::put(op.key.clone(), op.value.clone().unwrap_or_default()),
            OpType::Del => Command::del(op.key.clone()),
        };
        let req = ClientRequest::Command {
            id: command_id,
            cmd: cmd.clone(),
        };

        let start = Instant::now();
        let start_ns = start.duration_since(self.baseline).as_nanos() as u64;

        let mut result_str = "error".to_string();
        let mut error_str: Option<String> = None;
        let mut success = false;
        let mut not_leader_count = 0u64;
        let timeout = false;
        let mut retries = 0;

        loop {
            if self.session.is_none() {
                if let Err(e) = self.connect().await {
                    error_str = Some(format!("connect failed: {}", e));
                    break;
                }
            }

            let session = self.session.as_mut().unwrap();
            match session.call(req.clone()).await {
                Ok(ClientResponse::NotLeader { leader_id, .. }) => {
                    not_leader_count += 1;
                    let new_idx = leader_id as usize;
                    if new_idx >= self.servers.len() {
                        error_str = Some(format!("invalid leader id {}", leader_id));
                        self.session = None;
                        break;
                    }
                    if retries > 5 {
                        error_str = Some("too many redirects".to_string());
                        self.session = None;
                        break;
                    }
                    self.current_leader = Some(new_idx);
                    self.session = None;
                    retries += 1;
                }
                Ok(ClientResponse::Pong) => {
                    result_str = "pong".to_string();
                    success = true;
                    break;
                }
                Ok(ClientResponse::Ok { .. }) => {
                    result_str = "ok".to_string();
                    success = true;
                    break;
                }
                Ok(ClientResponse::Value { value, .. }) => {
                    result_str = format!("value:{:?}", value);
                    success = true;
                    break;
                }
                Ok(ClientResponse::BadCommand { reason, .. }) => {
                    result_str = "bad_command".to_string();
                    error_str = Some(reason);
                    break;
                }
                Err(e) => {
                    log::warn!(
                        "worker {} request error (will retry): {}",
                        self.worker_id,
                        e
                    );
                    self.session = None;
                    self.current_leader = None;
                    if retries > 5 {
                        error_str = Some(format!("request failed: {}", e));
                        break;
                    }
                    retries += 1;
                }
            }
        }

        let end = Instant::now();
        let latency_ns = end.duration_since(start).as_nanos() as u64;

        stats.record(latency_ns, success, not_leader_count > 0, timeout);

        let record = OpRecord {
            start_ns,
            end_ns: start_ns + latency_ns,
            worker_id: self.worker_id,
            command_id,
            op_type: match op.op_type {
                OpType::Get => "get".to_string(),
                OpType::Put => "put".to_string(),
                OpType::Del => "del".to_string(),
            },
            key: op.key.clone(),
            value: op.value.clone(),
            result: result_str,
            error: error_str,
        };
        let _ = record_tx.send(record);

        success
    }
}

async fn closed_loop_worker(
    worker_id: usize,
    args: Args,
    servers: Vec<String>,
    stats: Arc<Stats>,
    record_tx: mpsc::UnboundedSender<OpRecord>,
    stop: Arc<tokio::sync::Notify>,
    stop_flag: Arc<AtomicBool>,
    baseline: Instant,
) {
    let mut wl = Workload::new(&args, worker_id, args.seed);
    let mut state = WorkerState::new(worker_id, servers, baseline);
    loop {
        if stop_flag.load(Ordering::Relaxed) {
            break;
        }
        let op = wl.next();
        tokio::select! {
            biased;
            _ = stop.notified() => break,
            _ = state.execute_op(&op, &stats, &record_tx), if !stop_flag.load(Ordering::Relaxed) => {}
        }
    }
}

async fn open_loop_worker(
    worker_id: usize,
    args: Args,
    servers: Vec<String>,
    stats: Arc<Stats>,
    record_tx: mpsc::UnboundedSender<OpRecord>,
    stop: Arc<tokio::sync::Notify>,
    stop_flag: Arc<AtomicBool>,
    baseline: Instant,
) {
    let target_rate = args
        .target_rate
        .expect("target-rate required in open-loop mode");
    let per_worker_rate = target_rate / args.workers.max(1) as f64;
    let lambda = per_worker_rate.max(1.0); // events per second
    let mean_interval = Duration::from_secs_f64(1.0 / lambda);

    let (op_tx, mut op_rx) = mpsc::channel::<Operation>(1024);

    let mut gen_rng = match args.seed {
        Some(s) => StdRng::seed_from_u64(s.wrapping_add(worker_id as u64).wrapping_add(0x9e3779b9)),
        None => StdRng::from_entropy(),
    };

    let generator = async {
        let mut wl = Workload::new(&args, worker_id, args.seed);
        let mut next_time = Instant::now();
        loop {
            if stop_flag.load(Ordering::Relaxed) {
                break;
            }
            let op = wl.next();
            if op_tx.try_send(op).is_err() {
                stats.counters.client_saturated.fetch_add(1, Ordering::Relaxed);
                sleep(Duration::from_micros(100)).await;
                continue;
            }
            // Poisson inter-arrival via exponential distribution.
            let u: f64 = gen_rng.gen::<f64>().max(1e-10);
            let interval = mean_interval.mul_f64(-u.ln());
            next_time += interval;
            let now = Instant::now();
            if next_time > now {
                sleep(next_time - now).await;
            }
        }
    };

    let processor = async {
        let mut state = WorkerState::new(worker_id, servers, baseline);
        loop {
            if stop_flag.load(Ordering::Relaxed) {
                break;
            }
            tokio::select! {
                biased;
                _ = stop.notified() => break,
                op = op_rx.recv() => {
                    match op {
                        Some(op) => {
                            state.execute_op(&op, &stats, &record_tx).await;
                        }
                        None => break,
                    }
                }
            }
        }
    };

    tokio::select! {
        _ = generator => {}
        _ = processor => {}
        _ = stop.notified() => {}
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    env_logger::init();
    let args = Args::parse();
    let cfg = ClientConfig::from_file(&args.config)?;

    std::fs::create_dir_all(&args.output)?;

    let stats = Arc::new(Stats::new());
    let (record_tx, mut record_rx) = mpsc::unbounded_channel::<OpRecord>();

    // Writer task for raw operation history.
    let output_dir = args.output.clone();
    let writer_handle = tokio::spawn(async move {
        let path = output_dir.join("operations.csv");
        let mut wtr = WriterBuilder::new()
            .has_headers(true)
            .from_path(path)
            .expect("create operations.csv");
        wtr.write_record(&[
            "start_ns",
            "end_ns",
            "worker_id",
            "command_id",
            "op_type",
            "key",
            "value",
            "result",
            "error",
        ])
        .ok();
        while let Some(rec) = record_rx.recv().await {
            wtr.write_record(&[
                rec.start_ns.to_string(),
                rec.end_ns.to_string(),
                rec.worker_id.to_string(),
                rec.command_id.to_string(),
                rec.op_type,
                rec.key,
                rec.value.unwrap_or_default(),
                rec.result,
                rec.error.unwrap_or_default(),
            ])
            .ok();
        }
        wtr.flush().ok();
    });

    let stop = Arc::new(tokio::sync::Notify::new());
    let stop_flag = Arc::new(AtomicBool::new(false));
    let mut handles = Vec::new();

    let global_start = Instant::now();

    for worker_id in 0..args.workers {
        let servers = cfg.servers.clone();
        let stats = stats.clone();
        let tx = record_tx.clone();
        let stop = stop.clone();
        let stop_flag = stop_flag.clone();
        let args = args.clone();
        let handle = tokio::spawn(async move {
            match args.mode {
                Mode::Closed => {
                    closed_loop_worker(
                        worker_id,
                        args,
                        servers,
                        stats,
                        tx,
                        stop,
                        stop_flag,
                        global_start,
                    )
                    .await
                }
                Mode::Open => {
                    open_loop_worker(
                        worker_id,
                        args,
                        servers,
                        stats,
                        tx,
                        stop,
                        stop_flag,
                        global_start,
                    )
                    .await
                }
            }
        });
        handles.push(handle);
    }

    // Time-series collector.
    let stats_for_ts = stats.clone();
    let ts_stop = stop.clone();
    let ts_stop_flag = stop_flag.clone();
    let ts_handle = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        let mut second = 0u64;
        loop {
            tokio::select! {
                _ = interval.tick() => {
                    if ts_stop_flag.load(Ordering::Relaxed) {
                        break;
                    }
                    let snap = stats_for_ts.snapshot_timeseries(second);
                    stats_for_ts.timeseries.lock().unwrap().push(snap);
                    second += 1;
                }
                _ = ts_stop.notified() => break,
            }
        }
    });

    let total_duration = Duration::from_secs(args.duration);
    sleep(total_duration).await;
    stop_flag.store(true, Ordering::Relaxed);
    stop.notify_waiters();

    for h in handles {
        let _ = h.await;
    }
    drop(record_tx);
    let _ = writer_handle.await;
    let _ = ts_handle.await;

    let elapsed = global_start.elapsed();
    let total_secs = elapsed.as_secs_f64().max(1e-6);
    let total_ops = stats.counters.total.load(Ordering::Relaxed);
    let errors = stats.counters.errors.load(Ordering::Relaxed);
    let not_leader = stats.counters.not_leader.load(Ordering::Relaxed);
    let timeouts = stats.counters.timeouts.load(Ordering::Relaxed);
    let client_saturated = stats.counters.client_saturated.load(Ordering::Relaxed);

    let h = stats.latencies.lock().unwrap();
    let latency = LatencyStats {
        min: h.min(),
        p50: h.value_at_quantile(0.5),
        p99: h.value_at_quantile(0.99),
        p999: h.value_at_quantile(0.999),
        max: h.max(),
    };

    // Effective throughput over the whole run (approximates measurement window
    // throughput under the assumption that load is generated uniformly).
    let throughput = total_ops as f64 / total_secs;

    let summary = Summary {
        protocol: args.protocol.clone(),
        mode: format!("{:?}", args.mode).to_lowercase(),
        workload: format!("{:?}", args.workload),
        workers: args.workers,
        target_rate: args.target_rate,
        duration_sec: args.duration,
        warmup_sec: args.warmup,
        key_count: args.key_count,
        value_size: args.value_size,
        total_ops,
        errors,
        not_leader_redirects: not_leader,
        timeouts,
        client_saturated,
        throughput_ops_sec: throughput,
        latency_ns: latency,
    };

    let summary_path = args.output.join("summary.json");
    std::fs::write(&summary_path, serde_json::to_string_pretty(&summary)?)?;

    let ts_path = args.output.join("timeseries.csv");
    let mut ts_wtr = WriterBuilder::new().from_path(ts_path)?;
    ts_wtr.write_record(&["second", "ops", "errors", "p50_ns", "p99_ns"])?;
    let series = stats.timeseries.lock().unwrap();
    for i in 1..series.len() {
        let prev = &series[i - 1];
        let cur = &series[i];
        let ops = cur.ops - prev.ops;
        let errs = cur.errors - prev.errors;
        ts_wtr.write_record(&[
            (cur.second - 1).to_string(),
            ops.to_string(),
            errs.to_string(),
            cur.p50_ns.to_string(),
            cur.p99_ns.to_string(),
        ])?;
    }
    ts_wtr.flush()?;

    println!("Benchmark complete. Summary written to {}", summary_path.display());
    println!(
        "Throughput: {:.2} ops/sec | Errors: {} | NotLeader: {} | Timeouts: {}",
        throughput, errors, not_leader, timeouts
    );
    println!(
        "Latency (ns): min={} p50={} p99={} p999={} max={}",
        latency.min, latency.p50, latency.p99, latency.p999, latency.max
    );

    Ok(())
}
