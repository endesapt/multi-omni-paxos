use common::{Command, CommandId, KVStore, KVStoreError};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::cmp;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Notify;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum InstanceState {
    Inprogress = 0,
    Committed = 1,
    Executed = 2,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Instance {
    pub ballot: i64,
    pub index: i64,
    pub client_id: i64,
    pub command_id: CommandId,
    pub state: i32,
    pub command: Option<Command>,
}

impl Instance {
    pub fn inprogress(
        ballot: i64,
        index: i64,
        command: &Command,
        client_id: i64,
        command_id: CommandId,
    ) -> Self {
        Self::new(
            ballot,
            index,
            InstanceState::Inprogress,
            command,
            client_id,
            command_id,
        )
    }

    fn new(
        ballot: i64,
        index: i64,
        state: InstanceState,
        command: &Command,
        client_id: i64,
        command_id: CommandId,
    ) -> Self {
        Self {
            ballot,
            index,
            client_id,
            command_id,
            state: state as i32,
            command: Some(command.clone()),
        }
    }

    pub fn is_inprogress(&self) -> bool {
        self.state == InstanceState::Inprogress as i32
    }

    pub fn is_committed(&self) -> bool {
        self.state == InstanceState::Committed as i32
    }

    pub fn is_executed(&self) -> bool {
        self.state == InstanceState::Executed as i32
    }

    pub fn commit(&mut self) {
        self.state = InstanceState::Committed as i32;
    }

    fn execute(&mut self, store: &mut Box<dyn KVStore + Send + Sync>) -> Result<Option<String>, KVStoreError> {
        self.state = InstanceState::Executed as i32;
        store.execute(self.command.as_ref().unwrap())
    }
}

pub fn insert(log: &mut HashMap<i64, Instance>, instance: Instance) -> bool {
    let it = log.get(&instance.index);
    if it.is_none() {
        log.insert(instance.index, instance);
        return true;
    }
    let it = it.unwrap();
    if it.is_committed() || it.is_executed() {
        assert_eq!(it.command, instance.command, "insert case 2");
        return false;
    }
    if instance.ballot > it.ballot {
        log.insert(instance.index, instance);
        return false;
    }
    if instance.ballot == it.ballot {
        assert_eq!(it.command, instance.command, "insert case 3");
    }
    false
}

struct LogInner {
    running: bool,
    kv_store: Box<dyn KVStore + Send + Sync>,
    log: HashMap<i64, Instance>,
    last_index: i64,
    last_executed: i64,
    global_last_executed: i64,
}

impl LogInner {
    fn new(kv_store: Box<dyn KVStore + Send + Sync>) -> Self {
        Self {
            running: true,
            kv_store,
            log: HashMap::new(),
            last_index: 0,
            last_executed: 0,
            global_last_executed: 0,
        }
    }

    fn insert(&mut self, instance: Instance) -> bool {
        insert(&mut self.log, instance)
    }

    fn is_executable(&self) -> bool {
        match self.log.get(&(self.last_executed + 1)) {
            Some(instance) => instance.is_committed(),
            None => false,
        }
    }

    fn execute(&mut self) -> (i64, CommandId, Result<Option<String>, KVStoreError>) {
        self.last_executed += 1;
        let instance = self.log.get_mut(&self.last_executed).expect("executable instance");
        let command_id = instance.command_id;
        (instance.client_id, command_id, instance.execute(&mut self.kv_store))
    }
}

pub struct Log {
    inner: Mutex<LogInner>,
    executable: Notify,
    committable: Notify,
}

impl Log {
    pub fn new(kv_store: Box<dyn KVStore + Send + Sync>) -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(LogInner::new(kv_store)),
            executable: Notify::new(),
            committable: Notify::new(),
        })
    }

    pub fn last_executed(&self) -> i64 {
        self.inner.lock().last_executed
    }

    pub fn global_last_executed(&self) -> i64 {
        self.inner.lock().global_last_executed
    }

    pub fn advance_last_index(&self) -> i64 {
        let mut inner = self.inner.lock();
        inner.last_index += 1;
        inner.last_index
    }

    pub fn set_last_index(&self, last_index: i64) {
        let mut inner = self.inner.lock();
        inner.last_index = last_index;
    }

    pub fn last_index(&self) -> i64 {
        self.inner.lock().last_index
    }

    pub fn stop(&self) {
        let mut inner = self.inner.lock();
        inner.running = false;
        self.executable.notify_one();
    }

    pub fn append(&self, instance: Instance) {
        let mut inner = self.inner.lock();
        let i = instance.index;
        if i <= inner.global_last_executed {
            return;
        }
        let mut committable = false;
        if inner.insert(instance) {
            inner.last_index = cmp::max(inner.last_index, i);
            committable = true;
        }
        drop(inner);
        if committable {
            self.committable.notify_waiters();
        }
    }

    pub async fn commit(&self, index: i64) {
        assert!(index > 0, "invalid index");
        let mut executable = false;
        loop {
            let future = self.committable.notified();
            {
                let mut inner = self.inner.lock();
                if let Some(instance) = inner.log.get_mut(&index) {
                    if instance.is_inprogress() {
                        instance.commit();
                    }
                    if inner.is_executable() {
                        executable = true;
                    }
                    break;
                }
            }
            future.await;
        }
        if executable {
            self.executable.notify_one();
        }
    }

    pub async fn execute(&self) -> Option<(i64, CommandId, Result<Option<String>, KVStoreError>)> {
        loop {
            let future = self.executable.notified();
            {
                let mut inner = self.inner.lock();
                if !inner.running {
                    return None;
                }
                if inner.is_executable() {
                    return Some(inner.execute());
                }
            }
            future.await;
        }
    }

    pub fn commit_until(&self, leader_last_executed: i64, ballot: i64) {
        assert!(leader_last_executed >= 0, "invalid leader_last_executed");
        assert!(ballot >= 0, "invalid ballot");

        let mut inner = self.inner.lock();
        for i in inner.last_executed + 1..=leader_last_executed {
            let it = inner.log.get_mut(&i);
            if let Some(instance) = it {
                assert!(ballot >= instance.ballot, "commit_until case 2");
                if instance.ballot == ballot {
                    instance.commit();
                }
            } else {
                break;
            }
        }
        if inner.is_executable() {
            self.executable.notify_one();
        }
    }

    pub fn trim_until(&self, leader_global_last_executed: i64) {
        let inner = &mut *self.inner.lock();
        while inner.global_last_executed < leader_global_last_executed {
            inner.global_last_executed += 1;
            let it = inner.log.remove(&inner.global_last_executed);
            assert!(it.unwrap().is_executed());
        }
    }

    pub fn instances(&self) -> Vec<Instance> {
        let inner = self.inner.lock();
        let mut instances = Vec::new();
        for i in inner.global_last_executed + 1..=inner.last_index {
            if let Some(instance) = inner.log.get(&i) {
                instances.push(instance.clone());
            }
        }
        instances
    }

    #[allow(dead_code)]
    pub fn at(&self, index: i64) -> Option<Instance> {
        self.inner.lock().log.get(&index).cloned()
    }

    pub fn get_log(&self) -> HashMap<i64, Instance> {
        let inner = self.inner.lock();
        let mut log = HashMap::new();
        log.clone_from(&inner.log);
        log
    }
}
