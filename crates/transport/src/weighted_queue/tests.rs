use super::*;
use std::{future::Future, task::Poll};

fn limits() -> Limits {
    Limits {
        updates: 3,
        bytes: 8,
        frames: 2,
        max_frame_bytes: 32,
    }
}

#[tokio::test]
async fn all_weights_remain_reserved_until_consumer_finishes() {
    let (sender, mut receiver) = channel(limits());
    sender
        .send(
            1,
            Weight {
                updates: 2,
                bytes: 5,
            },
        )
        .await
        .unwrap();
    let delivery = receiver.recv().await.unwrap();
    assert_eq!(sender.usage().frames, 1);
    let blocked = sender.send(
        2,
        Weight {
            updates: 2,
            bytes: 4,
        },
    );
    tokio::pin!(blocked);
    assert!(matches!(
        futures_poll(blocked.as_mut()).await,
        Poll::Pending
    ));
    assert_eq!(sender.usage().updates, 2);
    assert_eq!(sender.usage().bytes, 5);
    drop(delivery);
    blocked.await.unwrap();
    drop(receiver.recv().await.unwrap());
    assert_eq!(sender.usage().frames, 0);
}

// Poll once without timers: a blocked operation must not take partial capacity.
async fn futures_poll<F: Future>(mut future: std::pin::Pin<&mut F>) -> Poll<F::Output> {
    std::future::poll_fn(|context| Poll::Ready(future.as_mut().poll(context))).await
}

#[tokio::test]
async fn cancellation_takes_no_partial_budget_and_empty_frames_are_bounded() {
    let (sender, mut receiver) = channel(limits());
    sender
        .send(
            1,
            Weight {
                updates: 3,
                bytes: 1,
            },
        )
        .await
        .unwrap();
    {
        let blocked = sender.send(
            2,
            Weight {
                updates: 1,
                bytes: 8,
            },
        );
        tokio::pin!(blocked);
        assert!(futures_poll(blocked.as_mut()).await.is_pending());
    }
    assert_eq!(sender.usage().bytes, 1);
    drop(receiver.recv().await.unwrap());
    sender.send(3, Weight::default()).await.unwrap();
    sender.send(4, Weight::default()).await.unwrap();
    let blocked = sender.send(5, Weight::default());
    tokio::pin!(blocked);
    assert!(futures_poll(blocked.as_mut()).await.is_pending());
    assert_eq!(sender.usage().frames, 2);
    drop(receiver.recv().await.unwrap());
    blocked.await.unwrap();
}

#[tokio::test]
async fn oversized_and_explicit_exclusive_frames_wait_for_complete_drain() {
    let (sender, mut receiver) = channel(limits());
    sender.send(1, Weight::default()).await.unwrap();
    let ordinary = receiver.recv().await.unwrap();
    let oversized = sender.send(
        2,
        Weight {
            updates: 10,
            bytes: 20,
        },
    );
    tokio::pin!(oversized);
    assert!(futures_poll(oversized.as_mut()).await.is_pending());
    drop(ordinary);
    oversized.await.unwrap();
    let delivery = receiver.recv().await.unwrap();
    assert_eq!(sender.usage().oversized_frames, 1);
    let next = sender.send(3, Weight::default());
    tokio::pin!(next);
    assert!(futures_poll(next.as_mut()).await.is_pending());
    drop(delivery);
    next.await.unwrap();
    let ordinary = receiver.recv().await.unwrap();
    let exclusive = sender.send_exclusive(4, Weight::default());
    tokio::pin!(exclusive);
    assert!(futures_poll(exclusive.as_mut()).await.is_pending());
    drop(ordinary);
    exclusive.await.unwrap();
    let exclusive = receiver.recv().await.unwrap();
    let next = sender.send(5, Weight::default());
    tokio::pin!(next);
    assert!(futures_poll(next.as_mut()).await.is_pending());
    drop(exclusive);
    next.await.unwrap();
}

#[tokio::test]
async fn hard_cap_and_close_release_budget_and_wake_waiting_senders() {
    let (sender, mut receiver) = channel(limits());
    assert!(matches!(
        sender
            .send(
                0,
                Weight {
                    updates: 0,
                    bytes: 33
                }
            )
            .await,
        Err(SendError::TooLarge(0))
    ));
    sender
        .send(
            1,
            Weight {
                updates: 3,
                bytes: 8,
            },
        )
        .await
        .unwrap();
    let delivery = receiver.recv().await.unwrap();
    let blocked = sender.send(
        2,
        Weight {
            updates: 1,
            bytes: 1,
        },
    );
    tokio::pin!(blocked);
    assert!(futures_poll(blocked.as_mut()).await.is_pending());
    receiver.close();
    assert!(matches!(blocked.await, Err(SendError::Closed(2))));
    drop(delivery);
    assert_eq!(sender.usage().frames, 0);
    assert!(receiver.recv().await.is_none());
}

#[tokio::test]
async fn receiver_drop_drains_queued_permits_but_preserves_consumer_permit() {
    let (sender, mut receiver) = channel(limits());
    sender
        .send(
            1,
            Weight {
                updates: 1,
                bytes: 2,
            },
        )
        .await
        .unwrap();
    sender
        .send(
            2,
            Weight {
                updates: 1,
                bytes: 2,
            },
        )
        .await
        .unwrap();
    let (value, permit) = receiver.recv().await.unwrap().into_parts();
    assert_eq!(value, 1);
    drop(receiver);
    assert_eq!(sender.usage().frames, 1);
    drop(permit);
    assert_eq!(sender.usage().frames, 0);
    assert!(sender.is_closed());
}

#[tokio::test]
async fn reservation_cancellation_and_shutdown_discard_queued_work() {
    let (sender, mut receiver) = channel::<u64>(limits());
    let reservation = sender
        .reserve(Weight {
            updates: 2,
            bytes: 4,
        })
        .await
        .unwrap();
    assert_eq!(sender.usage().frames, 1);
    drop(reservation);
    assert_eq!(sender.usage().frames, 0);
    sender
        .send(
            1,
            Weight {
                updates: 2,
                bytes: 4,
            },
        )
        .await
        .unwrap();
    sender.close();
    assert_eq!(sender.usage().frames, 0);
    assert!(receiver.recv().await.is_none());
}

#[tokio::test]
async fn final_sender_drop_finishes_receiver_after_queued_work() {
    let (sender, mut receiver) = channel(limits());
    sender.send(1, Weight::default()).await.unwrap();
    drop(sender);
    assert_eq!(*receiver.recv().await.unwrap().value(), 1);
    assert!(receiver.recv().await.is_none());
}
