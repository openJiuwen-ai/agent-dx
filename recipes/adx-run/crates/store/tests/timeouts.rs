use adx_agent_store::{RedisRepository, Repository};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

#[tokio::test]
async fn catalog_scan_uses_background_connection_and_configured_timeout() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let mut foreground = None;
        let mut scans = 0;
        for background in [false, true] {
            let (socket, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
                .await
                .unwrap()
                .unwrap();
            let (reader, mut writer) = socket.into_split();
            let mut reader = BufReader::new(reader);
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).await.unwrap() == 0 {
                    break;
                }
                let count: usize = line.trim().strip_prefix('*').unwrap().parse().unwrap();
                let mut command = Vec::new();
                for _ in 0..count {
                    line.clear();
                    reader.read_line(&mut line).await.unwrap();
                    let length: usize = line.trim().strip_prefix('$').unwrap().parse().unwrap();
                    let mut value = vec![0; length + 2];
                    reader.read_exact(&mut value).await.unwrap();
                    value.truncate(length);
                    command.push(value);
                }
                if command[0].eq_ignore_ascii_case(b"PING") {
                    assert!(!background);
                    writer.write_all(b"+PONG\r\n").await.unwrap();
                    // Keep the foreground connection open while accepting the scan connection.
                    foreground = Some((reader, writer));
                    break;
                } else if command[0].eq_ignore_ascii_case(b"SCAN") {
                    assert!(background && foreground.is_some());
                    // Redis 1.7 defaults to 500 ms. Each SCAN fits the one-second command deadline, the full scan does not.
                    tokio::time::sleep(Duration::from_millis(700)).await;
                    let prefix = std::str::from_utf8(&command[3])
                        .unwrap()
                        .strip_suffix('*')
                        .unwrap();
                    assert_eq!(
                        prefix,
                        format!(
                            "adx:v2:slow-catalog:alias:{}",
                            adx_agent_core::encode_key_prefix(&["tenant", "app"])
                        )
                    );
                    assert_eq!(command[1], if scans == 0 { b"0" } else { b"9" });
                    let next = if scans == 0 { "9" } else { "0" };
                    scans += 1;
                    let mut reply = format!("*2\r\n$1\r\n{next}\r\n*4\r\n");
                    for suffix in ["aa", "bb", "cc", "aa"] {
                        let key = format!("{prefix}{suffix}");
                        reply.push_str(&format!("${}\r\n{key}\r\n", key.len()));
                    }
                    writer.write_all(reply.as_bytes()).await.unwrap();
                } else if command[0].eq_ignore_ascii_case(b"MGET") {
                    assert!(background);
                    assert_eq!(scans, 2);
                    assert_eq!(command.len(), 4);
                    assert_ne!(command[1], command[2]);
                    let record = r#"{"revision":"r","value":{}}"#;
                    let item = format!("${}\r\n{record}\r\n", record.len());
                    writer
                        .write_all(format!("*3\r\n$-1\r\n{item}$-1\r\n").as_bytes())
                        .await
                        .unwrap();
                } else if command[0].eq_ignore_ascii_case(b"EVAL") {
                    assert_eq!(command[2], b"2");
                    assert!(command[3].ends_with(b"aa"));
                    assert!(command[4].ends_with(b"cc"));
                    writer.write_all(b"*2\r\n$-1\r\n$-1\r\n").await.unwrap();
                    return;
                } else {
                    writer.write_all(b"+OK\r\n").await.unwrap();
                }
            }
        }
    });
    let repository = RedisRepository::connect(
        &format!("redis://{address}"),
        "slow-catalog",
        Duration::from_secs(1),
    )
    .await
    .unwrap();
    let result = repository
        .catalog_keys("alias", &["tenant", "app"], None)
        .await
        .unwrap();
    assert_eq!(result.len(), 3);
    assert_eq!(repository.catalog_records(&result).await.unwrap().len(), 1);
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap();
}
