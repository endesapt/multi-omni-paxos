use crate::paxos_log::{insert, Instance, Log};
use crate::peer_transport::{MessageType, TcpLink};
use common::{Command, CommandId};
use parking_lot::Mutex;
use rand::distributions::{Distribution, Uniform};
use serde::{Deserialize, Serialize};
use std::cmp;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, Notify};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

const ID_BITS: i64 = 0xff;
const ROUND_INCREMENT: i64 = ID_BITS + 1;
const MAX_NUM_PEERS: i64 = 0xf;
const RPC_TIMEOUT: Duration = Duration::from_millis(5000);

fn extract_leader(ballot: i64) -> i64 {
    ballot & ID_BITS
}

fn is_leader(ballot: i64, id: i64) -> bool {
    extract_leader(ballot) == id
}

fn is_someone_else_leader(ballot: i64, id: i64) -> bool {
    !is_leader(ballot, id) && extract_leader(ballot) < MAX_NUM_PEERS
}

#[derive(PartialEq, Eq, Debug, Clone, Copy)]
pub enum ResultType {
    Ok,
    Retry,
    SomeoneElseLeader(i64),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PrepareRequest {
    pub ballot: i64,
    pub sender: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PrepareResponse {
    pub r#type: i32,
    pub ballot: i64,
    pub instances: Vec<Instance>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AcceptRequest {
    pub instance: Option<Instance>,
    pub sender: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AcceptResponse {
    pub r#type: i32,
    pub ballot: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CommitRequest {
    pub ballot: i64,
    pub last_executed: i64,
    pub global_last_executed: i64,
    pub sender: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CommitResponse {
    pub r#type: i32,
    pub ballot: i64,
    pub last_executed: i64,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub enum ResponseType {
    Ok = 0,
    Reject = 1,
}

pub struct Peer {
    pub id: i64,
    pub stub: Arc<TcpLink>,
}

struct MultiPaxosInner {
    ballot: AtomicI64,
    log: Arc<Log>,
    id: i64,
    num_peers: i64,
    commit_received: AtomicBool,
    commit_interval: u64,
    peers: Mutex<Vec<Peer>>,
    next_channel_id: AtomicU64,
    channels: Arc<tokio::sync::Mutex<HashMap<u64, mpsc::Sender<String>>>>,
    became_leader: Notify,
    became_follower: Notify,
    prepare_task_running: AtomicBool,
    commit_task_running: AtomicBool,
}

impl MultiPaxosInner {
    fn new(
        log: Arc<Log>,
        config: &serde_json::Value,
        peers: Vec<Peer>,
        channels: Arc<tokio::sync::Mutex<HashMap<u64, mpsc::Sender<String>>>>,
    ) -> Self {
        let commit_interval = config["commit_interval"].as_u64().unwrap_or(300);
        let id = config["id"].as_i64().unwrap();
        let num_peers = config["peers"].as_array().unwrap().len() as i64;

        Self {
            ballot: AtomicI64::new(MAX_NUM_PEERS),
            log,
            id,
            num_peers,
            commit_received: AtomicBool::new(false),
            commit_interval,
            peers: Mutex::new(peers),
            next_channel_id: AtomicU64::new(1),
            channels,
            prepare_task_running: AtomicBool::new(false),
            commit_task_running: AtomicBool::new(false),
            became_leader: Notify::new(),
            became_follower: Notify::new(),
        }
    }

    fn ballot(&self) -> i64 {
        self.ballot.load(Ordering::Relaxed)
    }

    fn next_ballot(&self) -> i64 {
        let mut next_ballot = self.ballot();
        next_ballot += ROUND_INCREMENT;
        next_ballot = (next_ballot & !ID_BITS) | self.id;
        next_ballot
    }

    fn become_leader(&self, new_ballot: i64, new_last_index: i64) {
        log::info!(
            "{} became a leader: ballot: {} -> {}",
            self.id,
            self.ballot(),
            new_ballot
        );
        self.log.set_last_index(new_last_index);
        self.ballot.store(new_ballot, Ordering::Relaxed);
        self.became_leader.notify_one();
    }

    fn become_follower(&self, new_ballot: i64) {
        if new_ballot <= self.ballot() {
            return;
        }
        let old_leader_id = extract_leader(self.ballot());
        let new_leader_id = extract_leader(new_ballot);
        if new_leader_id != self.id
            && (old_leader_id == self.id || old_leader_id == MAX_NUM_PEERS)
        {
            log::info!(
                "{} became a follower: ballot: {} -> {}",
                self.id,
                self.ballot(),
                new_ballot
            );
            self.became_follower.notify_one();
        }
        self.ballot.store(new_ballot, Ordering::Relaxed);
    }

    async fn sleep_for_commit_interval(&self) {
        sleep(Duration::from_millis(self.commit_interval)).await;
    }

    async fn sleep_for_random_interval(&self) {
        let ci = self.commit_interval as u64;
        let dist = Uniform::new(0, (ci / 2).max(1));
        let sleep_time = ci + ci / 2 + dist.sample(&mut rand::thread_rng());
        sleep(Duration::from_millis(sleep_time)).await;
    }

    fn received_commit(&self) -> bool {
        self.commit_received.swap(false, Ordering::Relaxed)
    }

    async fn prepare_task_fn(&self) {
        while self.prepare_task_running.load(Ordering::Relaxed) {
            self.became_follower.notified().await;
            while self.prepare_task_running.load(Ordering::Relaxed) {
                // Wait until enough peers are connected to form a quorum.
                while self.peers.lock().len() < (self.num_peers - 1) as usize {
                    sleep(Duration::from_millis(100)).await;
                }
                self.sleep_for_random_interval().await;
                if self.received_commit() {
                    continue;
                }
                let next_ballot = self.next_ballot();
                if let Some((last_index, log)) = self.run_prepare_phase(next_ballot).await {
                    self.become_leader(next_ballot, last_index);
                    self.replay(next_ballot, log).await;
                    break;
                }
            }
        }
    }

    async fn commit_task_fn(&self) {
        while self.commit_task_running.load(Ordering::Relaxed) {
            self.became_leader.notified().await;
            let mut gle = self.log.global_last_executed();
            while self.commit_task_running.load(Ordering::Relaxed) {
                let ballot = self.ballot();
                if !is_leader(ballot, self.id) {
                    break;
                }
                gle = self.run_commit_phase(ballot, gle).await;
                self.sleep_for_commit_interval().await;
            }
        }
    }

    async fn run_prepare_phase(
        &self,
        ballot: i64,
    ) -> Option<(i64, HashMap<i64, Instance>)> {
        let num_peers = self.num_peers;

        if ballot <= self.ballot() {
            return None;
        }

        let mut num_oks = 1;
        let mut log = self.log.get_log();
        let mut max_last_index = self.log.last_index();
        if num_oks > num_peers / 2 {
            return Some((max_last_index, log));
        }

        let request = serde_json::to_string(&PrepareRequest { ballot, sender: self.id }).unwrap();
        let (channel_id, mut response_recv) = self.add_channel(num_peers).await;

        for peer in self.peers.lock().iter() {
            if peer.id != self.id {
                let request = request.clone();
                let stub = peer.stub.clone();
                let sender = self.id;
                tokio::spawn(async move {
                    stub.send(MessageType::PrepareRequest, channel_id, sender, request);
                });
            }
        }

        loop {
            match timeout(RPC_TIMEOUT, response_recv.recv()).await {
                Ok(Some(response_result)) => {
                    log::debug!("{} prepare response: {}", self.id, response_result);
                    let prepare_response: PrepareResponse =
                        serde_json::from_str(&response_result).unwrap();
                    if prepare_response.r#type == ResponseType::Ok as i32 {
                        num_oks += 1;
                        for instance in prepare_response.instances {
                            max_last_index = cmp::max(max_last_index, instance.index);
                            insert(&mut log, instance);
                        }
                    } else {
                        self.become_follower(prepare_response.ballot);
                        break;
                    }
                    if num_oks > num_peers / 2 {
                        self.remove_channel(channel_id, response_recv).await;
                        return Some((max_last_index, log));
                    }
                }
                _ => {
                    log::warn!("{} prepare phase timed out", self.id);
                    break;
                }
            }
        }
        self.remove_channel(channel_id, response_recv).await;
        None
    }

    async fn run_accept_phase(
        &self,
        ballot: i64,
        index: i64,
        command: &Command,
        client_id: i64,
        command_id: CommandId,
    ) -> ResultType {
        let num_peers = self.num_peers;
        if self.peers.lock().len() < (num_peers - 1) as usize {
            return ResultType::Retry;
        }
        let mut num_oks = 0;

        if ballot == self.ballot() {
            num_oks += 1;
            let instance = Instance::inprogress(ballot, index, command, client_id, command_id);
            self.log.append(instance);
            if num_oks > num_peers / 2 {
                self.log.commit(index).await;
                return ResultType::Ok;
            }
        } else {
            let current_leader_id = extract_leader(self.ballot());
            return ResultType::SomeoneElseLeader(current_leader_id);
        }

        let request = serde_json::to_string(&AcceptRequest {
            instance: Some(Instance::inprogress(
                ballot,
                index,
                command,
                client_id,
                command_id,
            )),
            sender: self.id,
        })
        .unwrap();
        let (channel_id, mut response_recv) = self.add_channel(num_peers).await;

        for peer in self.peers.lock().iter() {
            if peer.id != self.id {
                let request = request.clone();
                let stub = peer.stub.clone();
                let sender = self.id;
                tokio::spawn(async move {
                    stub.send(MessageType::AcceptRequest, channel_id, sender, request);
                });
            }
        }

        loop {
            match timeout(RPC_TIMEOUT, response_recv.recv()).await {
                Ok(Some(response_result)) => {
                    let accept_response: AcceptResponse =
                        serde_json::from_str(&response_result).unwrap();
                    if accept_response.r#type == ResponseType::Ok as i32 {
                        num_oks += 1;
                    } else {
                        self.become_follower(accept_response.ballot);
                        break;
                    }
                    if num_oks > num_peers / 2 {
                        self.log.commit(index).await;
                        self.remove_channel(channel_id, response_recv).await;
                        return ResultType::Ok;
                    }
                }
                _ => {
                    log::warn!("{} accept phase timed out", self.id);
                    break;
                }
            }
        }
        if !is_leader(self.ballot(), self.id) {
            self.remove_channel(channel_id, response_recv).await;
            return ResultType::SomeoneElseLeader(extract_leader(self.ballot()));
        }
        self.remove_channel(channel_id, response_recv).await;
        ResultType::Retry
    }

    async fn run_commit_phase(&self, ballot: i64, global_last_executed: i64) -> i64 {
        let num_peers = self.num_peers;
        if self.peers.lock().len() < (num_peers - 1) as usize {
            return global_last_executed;
        }
        let mut num_oks = 0;
        let mut min_last_executed = self.log.last_executed();

        num_oks += 1;
        self.log.trim_until(global_last_executed);
        if num_oks == num_peers {
            return min_last_executed;
        }

        let request = serde_json::to_string(&CommitRequest {
            ballot,
            last_executed: min_last_executed,
            global_last_executed,
            sender: self.id,
        })
        .unwrap();
        let (channel_id, mut response_recv) = self.add_channel(num_peers).await;

        for peer in self.peers.lock().iter() {
            if peer.id != self.id {
                let request = request.clone();
                let stub = peer.stub.clone();
                let sender = self.id;
                tokio::spawn(async move {
                    stub.send(MessageType::CommitRequest, channel_id, sender, request);
                });
            }
        }

        loop {
            match timeout(RPC_TIMEOUT, response_recv.recv()).await {
                Ok(Some(response_result)) => {
                    let commit_response: CommitResponse =
                        serde_json::from_str(&response_result).unwrap();
                    if commit_response.r#type == ResponseType::Ok as i32 {
                        num_oks += 1;
                        if commit_response.last_executed < min_last_executed {
                            min_last_executed = commit_response.last_executed;
                        }
                    } else {
                        self.become_follower(commit_response.ballot);
                        break;
                    }
                    if num_oks == num_peers {
                        self.remove_channel(channel_id, response_recv).await;
                        return min_last_executed;
                    }
                }
                _ => {
                    log::warn!("{} commit phase timed out", self.id);
                    break;
                }
            }
        }
        self.remove_channel(channel_id, response_recv).await;
        global_last_executed
    }

    async fn replay(&self, ballot: i64, log: HashMap<i64, Instance>) {
        for (_, instance) in log {
            let command = instance.command.unwrap();
            let mut r;
            loop {
                r = self
                    .run_accept_phase(
                        ballot,
                        instance.index,
                        &command,
                        instance.client_id,
                        instance.command_id,
                    )
                    .await;
                if r != ResultType::Retry {
                    break;
                }
            }
            if let ResultType::SomeoneElseLeader(_) = r {
                return;
            }
        }
    }

    async fn add_channel(&self, _num_peers: i64) -> (u64, mpsc::Receiver<String>) {
        let (response_send, response_recv) = mpsc::channel(self.num_peers as usize - 1);
        let channel_id = self.next_channel_id.fetch_add(1, Ordering::Relaxed);
        let mut channels = self.channels.lock().await;
        channels.insert(channel_id, response_send);
        (channel_id, response_recv)
    }

    async fn remove_channel(
        &self,
        channel_id: u64,
        mut response_recv: mpsc::Receiver<String>,
    ) {
        let mut channels = self.channels.lock().await;
        channels.remove(&channel_id);
        response_recv.close();
    }
}

pub struct MultiPaxos {
    inner: Arc<MultiPaxosInner>,
}

pub struct MultiPaxosHandle {
    prepare_task_handle: JoinHandle<()>,
    commit_task_handle: JoinHandle<()>,
}

impl MultiPaxos {
    pub fn new(
        log: Arc<Log>,
        config: &serde_json::Value,
        peers: Vec<Peer>,
        channels: Arc<tokio::sync::Mutex<HashMap<u64, mpsc::Sender<String>>>>,
    ) -> Self {
        Self {
            inner: Arc::new(MultiPaxosInner::new(log, config, peers, channels)),
        }
    }

    pub fn start(&self) -> MultiPaxosHandle {
        MultiPaxosHandle {
            prepare_task_handle: self.start_prepare_task(),
            commit_task_handle: self.start_commit_task(),
        }
    }

    pub async fn stop(&self, handle: MultiPaxosHandle) {
        self.stop_commit_task(handle.commit_task_handle).await;
        self.stop_prepare_task(handle.prepare_task_handle).await;
    }

    fn start_prepare_task(&self) -> JoinHandle<()> {
        log::info!("{} starting prepare task", self.inner.id);
        self.inner
            .prepare_task_running
            .store(true, Ordering::Relaxed);
        let inner = self.inner.clone();
        tokio::spawn(async move {
            inner.became_follower.notify_one();
            inner.prepare_task_fn().await;
        })
    }

    async fn stop_prepare_task(&self, handle: JoinHandle<()>) {
        log::info!("{} stopping prepare task", self.inner.id);
        self.inner
            .prepare_task_running
            .store(false, Ordering::Relaxed);
        self.inner.became_follower.notify_one();
        handle.await.unwrap();
    }

    fn start_commit_task(&self) -> JoinHandle<()> {
        self.inner
            .commit_task_running
            .store(true, Ordering::Relaxed);
        let inner = self.inner.clone();
        tokio::spawn(async move {
            inner.commit_task_fn().await;
        })
    }

    async fn stop_commit_task(&self, handle: JoinHandle<()>) {
        log::info!("{} stopping commit task", self.inner.id);
        self.inner
            .commit_task_running
            .store(false, Ordering::Relaxed);
        self.inner.became_leader.notify_one();
        handle.await.unwrap();
    }

    pub async fn replicate(
        &self,
        command: &Command,
        client_id: i64,
        command_id: CommandId,
    ) -> ResultType {
        let ballot = self.inner.ballot();
        if is_leader(ballot, self.inner.id) {
            return self
                .inner
                .run_accept_phase(
                    ballot,
                    self.inner.log.advance_last_index(),
                    command,
                    client_id,
                    command_id,
                )
                .await;
        }
        if is_someone_else_leader(ballot, self.inner.id) {
            return ResultType::SomeoneElseLeader(extract_leader(ballot));
        }
        ResultType::Retry
    }

    pub async fn prepare(&self, request: PrepareRequest) -> PrepareResponse {
        log::info!("{} <--prepare-- {}", self.inner.id, request.sender);

        if request.ballot > self.inner.ballot() {
            self.inner.become_follower(request.ballot);
            return PrepareResponse {
                r#type: ResponseType::Ok as i32,
                ballot: self.inner.ballot(),
                instances: self.inner.log.instances(),
            };
        }
        PrepareResponse {
            r#type: ResponseType::Reject as i32,
            ballot: self.inner.ballot(),
            instances: vec![],
        }
    }

    pub async fn accept(&self, request: AcceptRequest) -> AcceptResponse {
        log::info!("{} <--accept--- {}", self.inner.id, request.sender);

        let mut response = AcceptResponse {
            r#type: ResponseType::Ok as i32,
            ballot: self.inner.ballot(),
        };
        let instance = request.instance.unwrap();
        let instance_ballot = instance.ballot;
        if instance.ballot >= self.inner.ballot() {
            self.inner.log.append(instance);
            if instance_ballot > self.inner.ballot() {
                self.inner.become_follower(instance_ballot);
            }
        }
        if instance_ballot < self.inner.ballot() {
            response.ballot = self.inner.ballot();
            response.r#type = ResponseType::Reject as i32;
        }
        response
    }

    pub async fn commit(&self, request: CommitRequest) -> CommitResponse {
        log::info!("{} <--commit--- {}", self.inner.id, request.sender);

        if request.ballot >= self.inner.ballot() {
            self.inner.commit_received.store(true, Ordering::Relaxed);
            self.inner
                .log
                .commit_until(request.last_executed, request.ballot);
            self.inner.log.trim_until(request.global_last_executed);
            if request.ballot > self.inner.ballot() {
                self.inner.become_follower(request.ballot);
            }
            return CommitResponse {
                r#type: ResponseType::Ok as i32,
                ballot: self.inner.ballot(),
                last_executed: self.inner.log.last_executed(),
            };
        }
        CommitResponse {
            r#type: ResponseType::Reject as i32,
            ballot: self.inner.ballot(),
            last_executed: 0,
        }
    }

    #[allow(dead_code)]
    pub fn id(&self) -> i64 {
        self.inner.id
    }

    #[allow(dead_code)]
    pub fn leader_id(&self) -> i64 {
        extract_leader(self.inner.ballot())
    }

    #[allow(dead_code)]
    pub fn is_leader(&self) -> bool {
        is_leader(self.inner.ballot(), self.inner.id)
    }

    pub fn add_peer(&self, peer_id: i64, stub: Arc<TcpLink>) {
        let mut peers = self.inner.peers.lock();
        if !peers.iter().any(|p| p.id == peer_id) {
            peers.push(Peer { id: peer_id, stub });
        }
    }

    pub fn send_to_peer(&self, peer_id: i64, msg_type: MessageType, channel_id: u64, msg: String) {
        if let Some(peer) = self.inner.peers.lock().iter().find(|p| p.id == peer_id) {
            peer.stub.send(msg_type, channel_id, self.inner.id, msg);
        } else {
            log::warn!("{}: no peer link to {}", self.inner.id, peer_id);
        }
    }
}

