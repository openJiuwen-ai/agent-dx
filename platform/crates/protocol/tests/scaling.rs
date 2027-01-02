use adx_protocol::control::RegisterNodeRequest;
use prost::Message;

#[derive(Clone, PartialEq, Message)]
struct LegacyHeartbeat {
    #[prost(string, tag = "1")]
    node_id: String,
    #[prost(uint64, tag = "9")]
    sequence: u64,
}

#[test]
fn scaling_heartbeat_survives_retry_and_legacy_readers() {
    let old = LegacyHeartbeat {
        node_id: "a".into(),
        sequence: 7,
    };
    let mut bytes = old.encode_to_vec();
    assert_eq!(
        RegisterNodeRequest::decode(&bytes[..])
            .unwrap()
            .encode_to_vec(),
        bytes
    );
    // Field 17 contains sample_seq=1. A legacy decoder skips the entire nested message.
    bytes.extend([0x8a, 1, 2, 8, 1]);
    let report = RegisterNodeRequest::decode(&bytes[..]).unwrap();
    assert_eq!(report.encode_to_vec(), bytes);
    assert_eq!(LegacyHeartbeat::decode(&bytes[..]).unwrap(), old);
}

#[derive(Clone, PartialEq, Message)]
struct LegacyQueueBudget {
    #[prost(uint64, tag = "3")]
    queue: u64,
    #[prost(uint64, tag = "4")]
    total: u64,
    #[prost(uint64, tag = "5")]
    deadline: u64,
    #[prost(string, tag = "7")]
    request: String,
}

#[test]
fn legacy_forwarding_preserves_the_deadline_and_drops_extension_eligibility() {
    use adx_protocol::control::CreateEnvironmentRequest;
    let old = LegacyQueueBudget {
        queue: 30,
        total: 90,
        deadline: 100_000,
        request: "retry".into(),
    };
    for source in ["default", "explicit"] {
        let mut create = CreateEnvironmentRequest::decode(&old.encode_to_vec()[..]).unwrap();
        assert!(create.schedule_timeout_source.is_empty());
        assert_eq!(create.schedule_limit_unix_ms, 0);
        create.schedule_timeout_source = source.into();
        create.schedule_limit_unix_ms = if source == "default" { 70_000 } else { 0 };
        let forwarded = LegacyQueueBudget::decode(&create.encode_to_vec()[..]).unwrap();
        assert_eq!(forwarded, old);
        let retry = CreateEnvironmentRequest::decode(&forwarded.encode_to_vec()[..]).unwrap();
        assert_eq!(retry.encode_to_vec(), old.encode_to_vec());
    }
}
