use std::collections::HashSet;
use std::fs;
use serde::{Deserialize, Serialize};
use log::info;
use std::fmt;

#[derive(Serialize, Deserialize, Debug)]
pub struct WhitelistEntry {
    pub address: String,
}

#[derive(Debug)]
pub struct ConfigError(String);

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for ConfigError {}

impl From<std::io::Error> for ConfigError {
    fn from(err: std::io::Error) -> ConfigError {
        ConfigError(err.to_string())
    }
}

impl From<serde_json::Error> for ConfigError {
    fn from(err: serde_json::Error) -> ConfigError {
        ConfigError(err.to_string())
    }
}

pub fn load_whitelist(path: &str) -> Result<HashSet<String>, ConfigError> {
    let content = fs::read_to_string(path)?;
    let entries: Vec<WhitelistEntry> = serde_json::from_str(&content)?;
    
    let mut whitelist = HashSet::new();
    for entry in entries {
        whitelist.insert(entry.address);
    }
    
    info!("Loaded {} addresses into whitelist", whitelist.len());
    
    Ok(whitelist)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_load_whitelist() {
        let whitelist = load_whitelist("sample_whitelist.json").unwrap();
        assert_eq!(whitelist.len(), 2);
        assert!(whitelist.contains("0x1234567890123456789012345678901234567890"));
        assert!(whitelist.contains("0xabcdef1234567890abcdef1234567890abcdef12"));
    }
}