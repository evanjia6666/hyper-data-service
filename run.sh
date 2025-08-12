#!/bin/bash

# Script to run the hyper-data-service

# Check if data directory and whitelist file are provided
if [ $# -ne 2 ]; then
    echo "Usage: $0 <data_directory> <whitelist_file>"
    echo "Example: $0 /hl/data sample_whitelist.json"
    exit 1
fi

DATA_DIR=$1
WHITELIST_FILE=$2

# Check if data directory exists
if [ ! -d "$DATA_DIR" ]; then
    echo "Error: Data directory $DATA_DIR does not exist"
    exit 1
fi

# Check if whitelist file exists
if [ ! -f "$WHITELIST_FILE" ]; then
    echo "Error: Whitelist file $WHITELIST_FILE does not exist"
    exit 1
fi

# Run the service
echo "Starting hyper-data-service..."
echo "Data directory: $DATA_DIR"
echo "Whitelist file: $WHITELIST_FILE"
echo "WebSocket server will be available at ws://127.0.0.1:8080"

RUST_LOG=info cargo run -- --data-dir "$DATA_DIR" --whitelist-file "$WHITELIST_FILE"