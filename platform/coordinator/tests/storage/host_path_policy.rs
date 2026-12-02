use super::*;
use adx_coordinator::storage::{DeniedHostPathInput, DENIED_HOST_PATH_LIMIT};

fn input(path: &str, reason: &str) -> DeniedHostPathInput {
    DeniedHostPathInput {
        path: path.into(),
        reason: reason.into(),
        comment: "ops ticket-123".into(),
    }
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn entries_are_created_overwritten_and_removed_under_one_revision() {
    let redis = common::Redis::new().await;
    let session = redis.store().await.begin(1).await.unwrap();
    assert_eq!(session.denied_host_paths().await.unwrap(), (0, vec![]));

    let (entry, revision, created) = session
        .add_denied_host_path(input("/mnt/workspaces/tenant-a", "over quota"))
        .await
        .unwrap();
    assert!(created);
    assert_eq!(revision, 1);
    assert_eq!(entry.path, "/mnt/workspaces/tenant-a");
    assert_eq!(entry.comment, "ops ticket-123");
    let first_denied_at = entry.created_at_unix_millis;
    assert!(first_denied_at > 0);

    // An overwrite refreshes the reason but keeps the moment the path first became
    // denied, and it still bumps the revision its subscribers follow.
    let (entry, revision, created) = session
        .add_denied_host_path(input("/mnt/workspaces/tenant-a", "still over quota"))
        .await
        .unwrap();
    assert!(!created);
    assert_eq!(revision, 2);
    assert_eq!(entry.reason, "still over quota");
    assert_eq!(entry.created_at_unix_millis, first_denied_at);

    let (revision, entries) = session.denied_host_paths().await.unwrap();
    assert_eq!(revision, 2);
    assert_eq!(entries, vec![entry]);

    // Removing an absent path is a no-op, including the revision.
    let (revision, removed) = session.remove_denied_host_path("/mnt/other").await.unwrap();
    assert!(!removed);
    assert_eq!(revision, 2);
    let (revision, removed) = session
        .remove_denied_host_path("/mnt/workspaces/tenant-a")
        .await
        .unwrap();
    assert!(removed);
    assert_eq!(revision, 3);
    assert_eq!(session.denied_host_paths().await.unwrap(), (3, vec![]));
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn invalid_paths_are_refused_and_the_set_is_bounded() {
    let redis = common::Redis::new().await;
    let session = redis.store().await.begin(1).await.unwrap();
    for path in ["relative", "/", "/mnt/*", "/mnt/../etc", "/mnt//workspaces"] {
        assert!(
            matches!(
                session.add_denied_host_path(input(path, "")).await,
                Err(Error::Invalid(_))
            ),
            "{path}"
        );
    }
    assert!(matches!(
        session
            .add_denied_host_path(DeniedHostPathInput {
                path: "/mnt/workspaces".into(),
                reason: "x".repeat(257),
                comment: String::new(),
            })
            .await,
        Err(Error::Invalid(_))
    ));
    assert_eq!(session.denied_host_paths().await.unwrap(), (0, vec![]));

    for index in 0..DENIED_HOST_PATH_LIMIT {
        session
            .add_denied_host_path(input(&format!("/mnt/path-{index}"), ""))
            .await
            .unwrap();
    }
    assert!(matches!(
        session
            .add_denied_host_path(input("/mnt/overflow", ""))
            .await,
        Err(Error::Conflict)
    ));
    // Overwriting an existing path does not grow the set, so it stays admissible.
    assert!(
        !session
            .add_denied_host_path(input("/mnt/path-0", "updated"))
            .await
            .unwrap()
            .2
    );
    let (_, entries) = session.denied_host_paths().await.unwrap();
    assert_eq!(entries.len(), DENIED_HOST_PATH_LIMIT);
    assert_eq!(entries[0].reason, "updated");
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn a_superseded_session_cannot_write_the_policy() {
    let redis = common::Redis::new().await;
    let store = redis.store().await;
    let first = store.begin(1).await.unwrap();
    first
        .add_denied_host_path(input("/mnt/workspaces", "over quota"))
        .await
        .unwrap();
    let second = store.begin(1).await.unwrap();
    // The old primary must not add an entry its subscribers already replaced, nor
    // remove one the new primary published a frame for.
    assert!(matches!(
        first.add_denied_host_path(input("/mnt/other", "")).await,
        Err(Error::Unavailable(_))
    ));
    assert!(matches!(
        first.remove_denied_host_path("/mnt/workspaces").await,
        Err(Error::Unavailable(_))
    ));
    let (revision, entries) = second.denied_host_paths().await.unwrap();
    assert_eq!(revision, 1);
    assert_eq!(entries.len(), 1);
    let (revision, removed) = second
        .remove_denied_host_path("/mnt/workspaces")
        .await
        .unwrap();
    assert!(removed);
    assert_eq!(revision, 2);
}
