// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================
//! Owning protocol normalization must transfer large bulk buffers unchanged.

use redis::Value;

use crate::stream_protocol::parse_auto_claim;
use crate::stream_protocol::parse_pending_entries;
use crate::stream_protocol::parse_range;
use crate::stream_protocol::parse_read_group;
use crate::stream_protocol::parse_single_read_group;
use crate::stream_protocol::trusted_attempt;

#[test]
fn test_parse_auto_claim_moves_wire_buffer_without_clone() {
    let mut wire = Vec::with_capacity(2 * 1024 * 1024);
    wire.resize(1024 * 1024, b'x');
    let allocation = wire.as_ptr();
    let capacity = wire.capacity();
    let value = Value::Array(vec![
        Value::BulkString(b"0-0".to_vec()),
        Value::Array(vec![Value::Array(vec![
            Value::BulkString(b"1-0".to_vec()),
            Value::Array(vec![
                Value::BulkString(b"wire".to_vec()),
                Value::BulkString(wire),
            ]),
        ])]),
        Value::Array(Vec::new()),
    ]);
    let (reply, missing) = parse_auto_claim(value).expect("valid reply");
    assert!(!missing);
    let Value::BulkString(wire) = reply.claimed[0].map.get("wire").expect("wire") else {
        panic!("bulk wire");
    };
    assert_eq!(
        wire.as_ptr(),
        allocation,
        "the owned RESP wire allocation must be moved, not copied"
    );
    assert_eq!(
        wire.capacity(),
        capacity,
        "owned normalization must preserve the original bulk allocation capacity"
    );
}

#[test]
fn test_parse_read_group_moves_resp2_and_resp3_wire_buffers() {
    for resp3 in [false, true] {
        let mut wire = Vec::with_capacity(2048);
        wire.resize(1024, b'x');
        let allocation = wire.as_ptr();
        let capacity = wire.capacity();
        let fields = if resp3 {
            Value::Map(vec![(
                Value::BulkString(b"wire".to_vec()),
                Value::BulkString(wire),
            )])
        } else {
            Value::Array(vec![
                Value::BulkString(b"wire".to_vec()),
                Value::BulkString(wire),
            ])
        };
        let rows = Value::Array(vec![Value::Array(vec![
            Value::BulkString(b"1-0".to_vec()),
            fields,
        ])]);
        let key = Value::BulkString(b"events".to_vec());
        let reply = if resp3 {
            Value::Map(vec![(key, rows)])
        } else {
            Value::Array(vec![Value::Array(vec![key, rows])])
        };
        let parsed = parse_read_group(reply)
            .expect("supported RESP reply")
            .expect("entries");
        assert_eq!(parsed.keys[0].key, "events");
        let Value::BulkString(wire) = parsed.keys[0].ids[0].map.get("wire").expect("wire") else {
            panic!("bulk wire");
        };
        assert_eq!(wire.as_ptr(), allocation);
        assert_eq!(wire.capacity(), capacity);
    }
}

#[test]
fn test_parse_single_read_group_validates_request_association() {
    let empty = Value::Array(Vec::new());
    let one_empty = Value::Array(vec![Value::Array(vec![
        Value::BulkString(b"events".to_vec()),
        Value::Array(Vec::new()),
    ])]);
    assert!(
        parse_single_read_group(Value::Nil, "events")
            .unwrap()
            .is_none()
    );
    assert!(parse_single_read_group(empty, "events").unwrap().is_none());
    assert!(
        parse_single_read_group(one_empty, "events")
            .unwrap()
            .is_none()
    );

    let entry = Value::Array(vec![Value::Array(vec![
        Value::BulkString(b"1-0".to_vec()),
        Value::Array(vec![
            Value::BulkString(b"payload".to_vec()),
            Value::BulkString(b"x".to_vec()),
        ]),
    ])]);
    let valid = Value::Array(vec![Value::Array(vec![
        Value::BulkString(b"events".to_vec()),
        entry.clone(),
    ])]);
    assert_eq!(
        parse_single_read_group(valid, "events")
            .unwrap()
            .unwrap()
            .id,
        "1-0"
    );

    let wrong_key_empty = Value::Array(vec![Value::Array(vec![
        Value::BulkString(b"other".to_vec()),
        Value::Array(Vec::new()),
    ])]);
    let two_streams = Value::Array(vec![
        Value::Array(vec![
            Value::BulkString(b"events".to_vec()),
            Value::Array(Vec::new()),
        ]),
        Value::Array(vec![
            Value::BulkString(b"other".to_vec()),
            Value::Array(Vec::new()),
        ]),
    ]);
    let two_entries = Value::Array(vec![Value::Array(vec![
        Value::BulkString(b"events".to_vec()),
        Value::Array(vec![
            Value::Array(vec![
                Value::BulkString(b"1-0".to_vec()),
                Value::Array(Vec::new()),
            ]),
            Value::Array(vec![
                Value::BulkString(b"2-0".to_vec()),
                Value::Array(Vec::new()),
            ]),
        ]),
    ])]);
    for invalid in [wrong_key_empty, two_streams, two_entries] {
        assert!(parse_single_read_group(invalid, "events").is_err());
    }
}

#[test]
fn test_parse_single_read_group_rejects_unassociated_resp3_maps() {
    let wrong_key = Value::Map(vec![(
        Value::BulkString(b"other".to_vec()),
        Value::Array(Vec::new()),
    )]);
    let multiple_streams = Value::Map(vec![
        (
            Value::BulkString(b"events".to_vec()),
            Value::Array(Vec::new()),
        ),
        (
            Value::BulkString(b"other".to_vec()),
            Value::Array(Vec::new()),
        ),
    ]);
    let row = Value::Array(vec![
        Value::BulkString(b"1-0".to_vec()),
        Value::Map(Vec::new()),
    ]);
    let multiple_entries = Value::Map(vec![(
        Value::BulkString(b"events".to_vec()),
        Value::Array(vec![row.clone(), row]),
    )]);
    for invalid in [wrong_key, multiple_streams, multiple_entries] {
        assert!(parse_single_read_group(invalid, "events").is_err());
    }
}

#[test]
fn test_parse_range_moves_wire_and_keeps_pending_tombstones() {
    let mut wire = Vec::with_capacity(2048);
    wire.resize(1024, b'x');
    let allocation = wire.as_ptr();
    let capacity = wire.capacity();
    let rows = Value::Array(vec![
        Value::Array(vec![
            Value::BulkString(b"1-0".to_vec()),
            Value::Array(vec![
                Value::BulkString(b"wire".to_vec()),
                Value::BulkString(wire),
            ]),
        ]),
        Value::Array(vec![Value::BulkString(b"2-0".to_vec()), Value::Nil]),
    ]);
    let reply = parse_range(rows).expect("stream rows");
    assert_eq!(reply.ids[1].id, "2-0");
    assert!(reply.ids[1].map.is_empty());
    let Value::BulkString(wire) = reply.ids[0].map.get("wire").expect("wire") else {
        panic!("bulk wire");
    };
    assert_eq!(wire.as_ptr(), allocation);
    assert_eq!(wire.capacity(), capacity);
}

#[test]
fn test_owned_stream_parsers_preserve_empty_and_reject_malformed_shapes() {
    assert!(parse_read_group(Value::Nil).expect("timeout").is_none());
    assert!(
        parse_read_group(Value::Array(Vec::new()))
            .expect("empty")
            .expect("reply")
            .keys
            .is_empty()
    );
    assert!(parse_range(Value::Nil).expect("empty").ids.is_empty());
    for bad in [
        Value::Int(1),
        Value::Array(vec![Value::Nil]),
        Value::Array(vec![Value::Array(vec![Value::Nil])]),
    ] {
        assert!(parse_read_group(bad.clone()).is_err());
        assert!(parse_range(bad).is_err());
    }
}

#[test]
fn test_parse_auto_claim_preserves_redis_6_2_nil_tombstones() {
    for tombstone in [Value::Nil, Value::Array(vec![Value::Nil])] {
        let value = Value::Array(vec![
            Value::BulkString(b"9-0".to_vec()),
            Value::Array(vec![tombstone]),
        ]);
        let (reply, has_missing_entries) = parse_auto_claim(value).unwrap();
        assert_eq!(reply.next_stream_id, "9-0");
        assert!(reply.claimed.is_empty());
        assert!(has_missing_entries);
    }
}

#[test]
fn test_parse_pending_entries_returns_delivery_count() {
    let value = Value::Array(vec![Value::Array(vec![
        Value::BulkString(b"1-0".to_vec()),
        Value::BulkString(b"worker-a".to_vec()),
        Value::Int(501),
        Value::Int(2),
    ])]);
    assert_eq!(
        parse_pending_entries(value).unwrap(),
        vec![crate::stream_protocol::PendingEntry {
            id: "1-0".into(),
            owner: "worker-a".into(),
            idle_ms: 501,
            times_delivered: 2,
        }]
    );
}

#[test]
fn test_trusted_attempt_requires_matching_id_owner_and_positive_count() {
    let entry = crate::stream_protocol::PendingEntry {
        id: "1-0".to_owned(),
        owner: "worker-a".to_owned(),
        idle_ms: 501,
        times_delivered: 3,
    };
    assert_eq!(
        trusted_attempt(&entry, "1-0", "worker-a").map(|value| value.get()),
        Some(3)
    );
    assert_eq!(trusted_attempt(&entry, "2-0", "worker-a"), None);
    assert_eq!(trusted_attempt(&entry, "1-0", "worker-b"), None);
    let zero = entry_with_count("1-0", "worker-a", 501, 0);
    assert_eq!(trusted_attempt(&zero, "1-0", "worker-a"), None);
    let overflow = entry_with_count("1-0", "worker-a", 501, u64::from(u32::MAX) + 1);
    assert_eq!(trusted_attempt(&overflow, "1-0", "worker-a"), None);
}

fn entry_with_count(
    id: &str,
    owner: &str,
    idle_ms: u64,
    times_delivered: u64,
) -> crate::stream_protocol::PendingEntry {
    crate::stream_protocol::PendingEntry {
        id: id.to_owned(),
        owner: owner.to_owned(),
        idle_ms,
        times_delivered,
    }
}

#[test]
fn test_parse_auto_claim_and_pending_entries_reject_invalid_replies() {
    assert!(parse_auto_claim(Value::Nil).is_err());
    assert!(parse_pending_entries(Value::Array(vec![Value::Nil])).is_err());
}

#[test]
fn test_parse_auto_claim_validates_cursor_and_returned_ids() {
    for invalid_id in [
        "bad",
        "",
        "1",
        "-1",
        "1-",
        "1-2-3",
        "18446744073709551616-0",
    ] {
        let reply = Value::Array(vec![
            Value::BulkString(invalid_id.as_bytes().to_vec()),
            Value::Array(vec![]),
        ]);
        assert!(
            parse_auto_claim(reply).is_err(),
            "accepted invalid cursor {invalid_id:?}"
        );

        let claimed = Value::Array(vec![
            Value::BulkString(b"0-0".to_vec()),
            Value::Array(vec![Value::BulkString(invalid_id.as_bytes().to_vec())]),
        ]);
        assert!(
            parse_auto_claim(claimed).is_err(),
            "accepted invalid claimed ID {invalid_id:?}"
        );

        let deleted = Value::Array(vec![
            Value::BulkString(b"0-0".to_vec()),
            Value::Array(vec![]),
            Value::Array(vec![Value::BulkString(invalid_id.as_bytes().to_vec())]),
        ]);
        assert!(
            parse_auto_claim(deleted).is_err(),
            "accepted invalid deleted ID {invalid_id:?}"
        );
    }

    let maximum = b"18446744073709551615-18446744073709551615".to_vec();
    let (reply, _) = parse_auto_claim(Value::Array(vec![
        Value::BulkString(maximum.clone()),
        Value::Array(vec![Value::Array(vec![
            Value::BulkString(maximum.clone()),
            Value::Array(Vec::new()),
        ])]),
        Value::Array(vec![Value::BulkString(b"01-002".to_vec())]),
    ]))
    .expect("valid maximum and leading-zero IDs");
    assert_eq!(
        reply.next_stream_id,
        String::from_utf8(maximum.clone()).unwrap()
    );
    assert_eq!(reply.claimed[0].id, String::from_utf8(maximum).unwrap());
    assert_eq!(reply.deleted_ids, vec!["01-002"]);
}

#[test]
fn test_parse_auto_claim_rejects_bare_valid_id() {
    let value = Value::Array(vec![
        Value::BulkString(b"0-0".to_vec()),
        Value::Array(vec![Value::BulkString(b"1-0".to_vec())]),
    ]);
    assert!(
        parse_auto_claim(value).is_err(),
        "non-JUSTID reply requires a full entry"
    );
}

#[test]
fn test_parse_auto_claim_rejects_multiple_entries_and_tombstones() {
    let entry = |id: &[u8]| {
        Value::Array(vec![
            Value::BulkString(id.to_vec()),
            Value::Array(Vec::new()),
        ])
    };
    for rows in [
        vec![entry(b"1-0"), entry(b"2-0")],
        vec![Value::Array(vec![Value::Nil]), entry(b"1-0"), entry(b"2-0")],
    ] {
        let reply = Value::Array(vec![
            Value::BulkString(b"0-0".to_vec()),
            Value::Array(rows),
            Value::Array(vec![Value::BulkString(b"01-002".to_vec())]),
        ]);
        assert!(parse_auto_claim(reply).is_err());
    }
}

#[test]
fn test_parse_auto_claim_accepts_one_entry_with_deleted_ids() {
    let value = Value::Array(vec![
        Value::BulkString(b"0-0".to_vec()),
        Value::Array(vec![Value::Array(vec![
            Value::BulkString(b"1-0".to_vec()),
            Value::Array(Vec::new()),
        ])]),
        Value::Array(vec![
            Value::BulkString(b"01-002".to_vec()),
            Value::BulkString(b"3-0".to_vec()),
        ]),
    ]);
    let (reply, missing) = parse_auto_claim(value).expect("valid live entry and deleted IDs");
    assert!(!missing);
    assert_eq!(reply.claimed.len(), 1);
    assert_eq!(reply.deleted_ids, vec!["01-002", "3-0"]);
}

#[test]
fn test_read_group_and_range_reject_invalid_entry_ids() {
    let invalid = Value::Array(vec![Value::Array(vec![
        Value::BulkString(b"bad".to_vec()),
        Value::Array(vec![]),
    ])]);
    assert!(parse_range(invalid.clone()).is_err());
    assert!(
        parse_read_group(Value::Array(vec![Value::Array(vec![
            Value::BulkString(b"events".to_vec()),
            invalid,
        ])]))
        .is_err()
    );
}

#[test]
fn test_parse_pending_entries_rejects_invalid_shapes() {
    assert!(parse_pending_entries(Value::Int(1)).is_err());
    assert!(parse_pending_entries(Value::Array(vec![Value::BulkString(b"bad".to_vec())])).is_err());
    assert!(parse_pending_entries(Value::Array(vec![Value::Array(vec![Value::Nil])])).is_err());
    assert!(
        parse_pending_entries(Value::Array(vec![Value::Array(vec![
            Value::BulkString(b"1-0".to_vec()),
            Value::BulkString(b"worker".to_vec()),
            Value::Int(-1),
            Value::Int(1),
        ])]))
        .is_err()
    );
    for invalid_count in [Value::Int(-1), Value::SimpleString("bad".into())] {
        assert!(
            parse_pending_entries(Value::Array(vec![Value::Array(vec![
                Value::BulkString(b"1-0".to_vec()),
                Value::BulkString(b"worker".to_vec()),
                Value::Int(1),
                invalid_count,
            ])]))
            .is_err()
        );
    }
}
