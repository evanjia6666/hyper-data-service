pub mod config;
pub mod database;
pub mod file_watcher;
pub mod websocket;

use clap::Parser;
use env_logger;
use log::{info, error};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

#[derive(Parser, Debug)]
#[clap(author, version, about, long_about = None)]
pub struct Args {
    /// Path to the node data directory
    #[clap(short, long, value_parser)]
    pub data_dir: String,

    /// Path to the whitelist file
    #[clap(short, long, value_parser)]
    pub whitelist_file: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    env_logger::init();
    
    let args = Args::parse();
    
    info!("Starting hyper-data service");
    info!("Data directory: {}", args.data_dir);
    info!("Whitelist file: {}", args.whitelist_file);
    
    // Initialize database
    let db = database::init_db(&args.data_dir)?;
    
    // Load whitelist
    let whitelist = config::load_whitelist(&args.whitelist_file)?;
    
    // Create shared state for WebSocket users
    let users = Arc::new(RwLock::new(HashMap::new()));
    
    // Start file watcher
    let (file_tx, file_rx) = tokio::sync::mpsc::channel(100);
    let data_dir_clone = args.data_dir.clone();
    let watcher_handle = tokio::spawn(async move {
        if let Err(e) = file_watcher::watch_files(data_dir_clone, file_tx).await {
            error!("File watcher error: {}", e);
        }
    });
    
    // Start WebSocket server
    let ws_handle = tokio::spawn({
        let db_clone = db.clone();
        let whitelist_clone = whitelist.clone();
        let users_clone = users.clone();
        async move {
            if let Err(e) = websocket::start_websocket_server(
                "127.0.0.1:8080".to_string(),
                db_clone,
                whitelist_clone,
                users_clone,
            ).await {
                error!("WebSocket server error: {}", e);
            }
        }
    });
    
    // Process file events
    let processor_handle = tokio::spawn({
        let users_clone = users.clone();
        async move {
            if let Err(e) = file_watcher::process_file_events(
                file_rx,
                db,
                whitelist,
                users_clone,
            ).await {
                error!("File processor error: {}", e);
            }
        }
    });
    
    // Wait for all tasks
    tokio::select! {
        _ = watcher_handle => {
            error!("File watcher exited");
        },
        _ = ws_handle => {
            error!("WebSocket server exited");
        },
        _ = processor_handle => {
            error!("File processor exited");
        },
    }
    
    Ok(())
}