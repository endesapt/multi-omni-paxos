use crate::command::Command;
use std::collections::HashMap;
use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum KVStoreError {
    #[error("key not found")]
    NotFound,
    #[error("put failed")]
    PutFailed,
}

/// Trait for a key-value store that can execute replicated commands.
pub trait KVStore: Send + Sync {
    fn get(&self, key: &str) -> Option<String>;
    fn put(&mut self, key: &str, value: &str) -> Result<(), KVStoreError>;
    fn del(&mut self, key: &str) -> Result<(), KVStoreError>;

    fn execute(&mut self, cmd: &Command) -> Result<Option<String>, KVStoreError> {
        match cmd {
            Command::Get { key } => Ok(self.get(key)),
            Command::Put { key, value } => {
                self.put(key, value)?;
                Ok(None)
            }
            Command::Del { key } => {
                self.del(key)?;
                Ok(None)
            }
        }
    }
}

/// In-memory HashMap based key-value store.
#[derive(Default, Debug)]
pub struct MemKVStore {
    map: HashMap<String, String>,
}

impl MemKVStore {
    pub fn new() -> Self {
        Self::default()
    }
}

impl KVStore for MemKVStore {
    fn get(&self, key: &str) -> Option<String> {
        self.map.get(key).cloned()
    }

    fn put(&mut self, key: &str, value: &str) -> Result<(), KVStoreError> {
        self.map.insert(key.to_string(), value.to_string());
        Ok(())
    }

    fn del(&mut self, key: &str) -> Result<(), KVStoreError> {
        self.map.remove(key);
        Ok(())
    }
}
