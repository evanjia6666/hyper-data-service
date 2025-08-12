use crate::database::{TradeData, save_trade_data, DatabaseError};
use crate::websocket::Users;
use crate::config::ConfigError;
use notify::{Config, Event, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use serde_json::Value;
use std::collections::HashSet;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use chrono::{Utc};
use rocksdb::DB;
use tokio::sync::mpsc::Sender;
use log::{info, warn, error};
use std::fmt;

#[derive(Debug)]
pub enum FileWatcherError {
    IoError(std::io::Error),
    JsonError(serde_json::Error),
    DatabaseError(DatabaseError),
    ConfigError(ConfigError),
    ChannelError(String),
    NotifyError(String),
}

impl fmt::Display for FileWatcherError {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            FileWatcherError::IoError(e) => write!(f, "IO error: {}", e),
            FileWatcherError::JsonError(e) => write!(f, "JSON error: {}", e),
            FileWatcherError::DatabaseError(e) => write!(f, "Database error: {}", e),
            FileWatcherError::ConfigError(e) => write!(f, "Config error: {}", e),
            FileWatcherError::ChannelError(e) => write!(f, "Channel error: {}", e),
            FileWatcherError::NotifyError(e) => write!(f, "Notify error: {}", e),
        }
    }
}

impl std::error::Error for FileWatcherError {}

impl From<std::io::Error> for FileWatcherError {
    fn from(err: std::io::Error) -> FileWatcherError {
        FileWatcherError::IoError(err)
    }
}

impl From<serde_json::Error> for FileWatcherError {
    fn from(err: serde_json::Error) -> FileWatcherError {
        FileWatcherError::JsonError(err)
    }
}

impl From<DatabaseError> for FileWatcherError {
    fn from(err: DatabaseError) -> FileWatcherError {
        FileWatcherError::DatabaseError(err)
    }
}

impl From<ConfigError> for FileWatcherError {
    fn from(err: ConfigError) -> FileWatcherError {
        FileWatcherError::ConfigError(err)
    }
}

impl From<notify::Error> for FileWatcherError {
    fn from(err: notify::Error) -> FileWatcherError {
        FileWatcherError::NotifyError(err.to_string())
    }
}

// Message type for file events
pub enum FileEvent {
    NewTrade(TradeData),
}

pub async fn watch_files(
    data_dir: String,
    tx: Sender<FileEvent>,
) -> Result<(), FileWatcherError> {
    let mut watcher = RecommendedWatcher::new(
        move |res: Result<Event, notify::Error>| {
            if let Ok(event) = res {
                if let EventKind::Create(_) = event.kind {
                    for path in event.paths {
                        if let Some(file_name) = path.file_name() {
                            if file_name.to_string_lossy().ends_with(".json") {
                                // Process the file in a separate task to avoid blocking the watcher
                                let tx_clone = tx.clone();
                                let path_clone = path.clone();
                                tokio::spawn(async move {
                                    if let Err(e) = process_trade_file(&path_clone, &tx_clone).await {
                                        error!("Error processing trade file {:?}: {}", path_clone, e);
                                    }
                                });
                            }
                        }
                    }
                }
            }
        },
        Config::default(),
    )?;
    
    // Watch the hourly trade directory
    let trades_dir = format!("{}/node_trades/hourly", data_dir);
    watcher.watch(Path::new(&trades_dir), RecursiveMode::Recursive)?;
    
    info!("Started watching directory: {}", trades_dir);
    
    // Keep the watcher running
    loop {
        tokio::time::sleep(Duration::from_secs(60)).await;
    }
}

async fn process_trade_file(
    file_path: &Path,
    tx: &Sender<FileEvent>,
) -> Result<(), FileWatcherError> {
    info!("Processing trade file: {:?}", file_path);
    
    let file = File::open(file_path)?;
    let reader = BufReader::new(file);
    
    for line in reader.lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        
        match serde_json::from_str::<Value>(&line) {
            Ok(json_value) => {
                // Extract trade data from JSON
                // This will need to be adjusted based on the actual JSON structure
                if let Some(user) = json_value.get("user").and_then(|v| v.as_str()) {
                    let trade_data = TradeData {
                        user: user.to_string(),
                        timestamp: json_value.get("timestamp").and_then(|v| v.as_u64()).unwrap_or(0),
                        symbol: json_value.get("symbol").and_then(|v| v.as_str()).unwrap_or("").to_string(),
                        price: json_value.get("price").and_then(|v| v.as_f64()).unwrap_or(0.0),
                        size: json_value.get("size").and_then(|v| v.as_f64()).unwrap_or(0.0),
                    };
                    
                    tx.send(FileEvent::NewTrade(trade_data)).await
                        .map_err(|e| FileWatcherError::ChannelError(e.to_string()))?;
                }
            }
            Err(e) => {
                warn!("Failed to parse JSON line: {}", e);
            }
        }
    }
    
    Ok(())
}

pub async fn process_file_events(
    mut rx: tokio::sync::mpsc::Receiver<FileEvent>,
    db: Arc<DB>,
    whitelist: HashSet<String>,
    users: Users,
) -> Result<(), FileWatcherError> {
    while let Some(event) = rx.recv().await {
        match event {
            FileEvent::NewTrade(trade_data) => {
                // Check if user is in whitelist
                if whitelist.contains(&trade_data.user) {
                    // Generate a unique key for this trade
                    let timestamp = Utc::now().timestamp_millis();
                    let key = format!("trade:{}:{}", trade_data.user, timestamp);
                    
                    // Save to database
                    if let Err(e) = save_trade_data(db.clone(), &key, &trade_data) {
                        error!("Failed to save trade data to database: {}", e);
                    } else {
                        info!("Saved trade data for user: {}", trade_data.user);
                    }
                    
                    // Send via WebSocket to connected clients
                    if let Err(e) = crate::websocket::broadcast_trade_data(users.clone(), trade_data.clone()).await {
                        error!("Failed to broadcast trade data via WebSocket: {}", e);
                    }
                } else {
                    info!("User {} not in whitelist, ignoring trade", trade_data.user);
                }
            }
        }
    }
    
    Ok(())
}