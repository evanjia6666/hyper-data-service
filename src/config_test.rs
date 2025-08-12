use hyper_data_service::config;
use std::collections::HashSet;

#[test]
fn test_load_whitelist() {
    let whitelist = config::load_whitelist("sample_whitelist.json").unwrap();
    assert_eq!(whitelist.len(), 2);
    assert!(whitelist.contains("0x1234567890123456789012345678901234567890"));
    assert!(whitelist.contains("0xabcdef1234567890abcdef1234567890abcdef12"));
}