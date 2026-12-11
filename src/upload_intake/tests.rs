use super::*;

fn job(n: usize) -> UploadJob {
    UploadJob {
        key: format!("{n:064x}"),
        entry_dir: String::new(),
        crate_name: format!("crate{n}"),
        client_epoch: 0,
        client_version: None,
    }
}

#[test]
fn a_full_queue_drops_its_oldest_upload() {
    let intake = UploadIntake::new(2);
    assert!(intake.push(job(1)), "the first offer starts the task");
    assert!(!intake.push(job(2)), "which the next ones find running");
    assert!(!intake.push(job(3)));
    assert_eq!(intake.state().dropped, 1, "the oldest went");
    assert_eq!(intake.next(), Some(job(2)));
    assert_eq!(intake.next(), Some(job(3)));
    assert_eq!(intake.next(), None);
    assert!(intake.push(job(4)), "a task that ended is started again");
}

#[test]
fn the_queue_holds_sixteen_full_publish_queues() {
    assert_eq!(UPLOAD_INTAKE_CAPACITY, 4096);
}

#[tokio::test]
async fn a_drain_gives_up_on_an_intent_that_never_gets_written() {
    let intake = UploadIntake::new(2);
    assert_eq!(intake.drain(Duration::from_secs(5)).await, 0, "idle");
    intake.push(job(1));
    intake.push(job(2));
    let _written_forever = intake.next();
    assert_eq!(intake.drain(Duration::from_millis(50)).await, 2);
}

#[tokio::test]
async fn a_drain_returns_as_soon_as_the_writer_is_done() {
    let intake = UploadIntake::new(2);
    assert!(intake.push(job(1)));
    let writer = Running(Arc::clone(&intake));
    let drain = tokio::spawn({
        let intake = Arc::clone(&intake);
        async move { intake.drain(Duration::from_secs(60)).await }
    });
    // Let the drain find the writer at work.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(intake.next(), Some(job(1)));
    assert_eq!(intake.next(), None);
    drop(writer);
    let left = tokio::time::timeout(Duration::from_secs(5), drain)
        .await
        .expect("the drain heard the writer finish")
        .unwrap();
    assert_eq!(left, 0);
}
