# Hyper Data Service

A Rust service that monitors Hyperliquid node trade data files, filters by a whitelist, stores data in RocksDB, and provides real-time data streaming via WebSocket.

## Features

- Monitors trade data files in `/hl/data/node_trades/hourly/{date}/{hour}` format
- Filters trades by user address whitelist
- Stores filtered trades in RocksDB
- Provides WebSocket endpoint for real-time data streaming
- Command-line configuration

## Prerequisites

- Rust (latest stable version)
- Cargo

## Setup

1. Clone the repository
2. Navigate to the project directory
3. Run `cargo build` to build the project

## Usage

```bash
cargo run -- --data-dir /path/to/data/dir --whitelist-file /path/to/whitelist.json
```

Or use the provided script:

```bash
./run.sh /path/to/data/dir /path/to/whitelist.json
```

### Parameters

- `--data-dir`: Path to the node data directory (containing the `node_trades` folder)
- `--whitelist-file`: Path to the JSON file containing whitelisted addresses

### Whitelist File Format

The whitelist file should be a JSON array of objects with `address` fields:

```json
[
  {
    "address": "0x1234567890123456789012345678901234567890"
  },
  {
    "address": "0xabcdef1234567890abcdef1234567890abcdef12"
  }
]
```

## WebSocket API

The service exposes a WebSocket server on `127.0.0.1:8080` that can be used to receive real-time trade data.

### Message Format

Messages sent via WebSocket follow this format:

```json
{
  "type": "trade",
  "data": {
    "user": "0x1234567890123456789012345678901234567890",
    "timestamp": 1678901234567,
    "symbol": "ETHUSD",
    "price": 1234.56,
    "size": 0.123
  }
}
```

## Database Structure

Trades are stored in RocksDB with keys in the format: `trade:{user_address}:{timestamp}`

## Logging

The service uses the `env_logger` crate for logging. To enable logging, set the `RUST_LOG` environment variable:

```bash
RUST_LOG=info cargo run -- --data-dir /path/to/data/dir --whitelist-file /path/to/whitelist.json
```

## Testing

Run the unit tests with:

```bash
cargo test
```

## Client Example

A simple HTML client example is provided in `client.html` that demonstrates how to connect to the WebSocket server and receive trade data.