use rocksdb::{DB, Options};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use log::info;
use std::fmt;

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct TradeData {
    pub user: String,
    pub timestamp: u64,
    pub symbol: String,
    pub price: f64,
    pub size: f64,
    // Add other fields as needed based on the actual trade data structure
}

#[derive(Debug)]
pub struct DatabaseError(String);

impl fmt::Display for DatabaseError {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for DatabaseError {}

impl From<rocksdb::Error> for DatabaseError {
    fn from(err: rocksdb::Error) -> DatabaseError {
        DatabaseError(err.to_string())
    }
}

impl From<serde_json::Error> for DatabaseError {
    fn from(err: serde_json::Error) -> DatabaseError {
        DatabaseError(err.to_string())
    }
}

pub fn init_db(data_dir: &str) -> Result<Arc<DB>, DatabaseError> {
    let path = format!("{}/rocksdb", data_dir);
    let mut opts = Options::default();
    opts.create_if_missing(true);
    opts.create_missing_column_families(true);
    
    let db = DB::open(&opts, &path)?;
    info!("Initialized RocksDB at {}", path);
    
    Ok(Arc::new(db))
}

pub fn save_trade_data(
    db: Arc<DB>,
    key: &str,
    trade_data: &TradeData,
) -> Result<(), DatabaseError> {
    let serialized = serde_json::to_vec(trade_data)?;
    db.put(key, serialized)?;
    Ok(())
}

pub fn get_trade_data(
    db: Arc<DB>,
    key: &str,
) -> Result<Option<TradeData>, DatabaseError> {
    match db.get(key)? {
        Some(value) => {
            let trade_data: TradeData = serde_json::from_slice(&value)?;
            Ok(Some(trade_data))
        }
        None => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;
    
    #[test]
    fn test_database_operations() {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().to_str().unwrap();
        
        let db = init_db(db_path).unwrap();
        
        let trade_data = TradeData {
            user: "0x1234567890123456789012345678901234567890".to_string(),
            timestamp: 1234567890,
            symbol: "ETHUSD".to_string(),
            price: 1234.56,
            size: 0.123,
        };
        
        let key = "test_key";
        save_trade_data(db.clone(), key, &trade_data).unwrap();
        
        let retrieved_data = get_trade_data(db, key).unwrap().unwrap();
        assert_eq!(retrieved_data.user, trade_data.user);
        assert_eq!(retrieved_data.timestamp, trade_data.timestamp);
        assert_eq!(retrieved_data.symbol, trade_data.symbol);
        assert_eq!(retrieved_data.price, trade_data.price);
        assert_eq!(retrieved_data.size, trade_data.size);
    }
}