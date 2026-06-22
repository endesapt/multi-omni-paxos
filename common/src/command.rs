use serde::{Deserialize, Serialize};

/// Unique identifier of a command within a client session.
pub type CommandId = u64;

/// Replicated key-value command.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Command {
    Get { key: String },
    Put { key: String, value: String },
    Del { key: String },
}

impl Command {
    pub fn get(key: impl Into<String>) -> Self {
        Self::Get { key: key.into() }
    }

    pub fn put(key: impl Into<String>, value: impl Into<String>) -> Self {
        Self::Put {
            key: key.into(),
            value: value.into(),
        }
    }

    pub fn del(key: impl Into<String>) -> Self {
        Self::Del { key: key.into() }
    }

    pub fn key(&self) -> &str {
        match self {
            Command::Get { key } | Command::Put { key, .. } | Command::Del { key } => key,
        }
    }
}
