//! Cloneable checkpoint completion: waiting never requires the writer's state lock.
use super::*;

#[derive(Default)]
pub(super) struct CheckpointCompletion {
    result: Mutex<Option<Result<(), StorageError>>>,
    changed: Condvar,
}

impl CheckpointCompletion {
    pub(super) fn poll(&self, wait: bool) -> Option<Result<(), StorageError>> {
        let Ok(mut result) = self.result.lock() else {
            return Some(Err(storage_error(StorageErrorKind::CommitStatusUnknown)));
        };
        // ADR-0420 decision 8: a write that blocks here, even under the
        // writer lease, reports its wait to the sole command writer's intake
        // when it runs on that writer's thread, so the intake keeps answering
        // the writer's queued work meanwhile.
        let _awaiting = (wait && result.is_none())
            .then(riffdb_storage_api::WriteAdmissionAwaiting::on_this_thread);
        while wait && result.is_none() {
            result = match self.changed.wait(result) {
                Ok(result) => result,
                Err(_) => {
                    return Some(Err(storage_error(StorageErrorKind::CommitStatusUnknown)));
                }
            };
        }
        result.clone()
    }

    /// Waits until the checkpoint finishes or `deadline` passes, whichever is
    /// first, and reports whether it finished. Holds no storage lock or gate.
    pub(super) fn wait_until(&self, deadline: std::time::Instant) -> bool {
        let Ok(mut result) = self.result.lock() else {
            return true;
        };
        while result.is_none() {
            let Some(remaining) = deadline.checked_duration_since(std::time::Instant::now()) else {
                return false;
            };
            result = match self.changed.wait_timeout(result, remaining) {
                Ok((result, _)) => result,
                Err(_) => return true,
            };
        }
        true
    }

    fn publish(&self, outcome: Result<(), StorageError>) {
        let mut result = match self.result.lock() {
            Ok(result) => result,
            Err(poisoned) => poisoned.into_inner(),
        };
        if result.is_none() {
            *result = Some(outcome);
        }
        self.changed.notify_all();
    }
}

pub(super) struct CheckpointPublisher(pub(super) Arc<CheckpointCompletion>);

impl CheckpointPublisher {
    pub(super) fn publish(self, result: Result<(), StorageError>) {
        self.0.publish(result);
    }
}

impl Drop for CheckpointPublisher {
    fn drop(&mut self) {
        // Thread spawn failure and unwinding must wake every admission waiter.
        // A successful published result cannot be overwritten by this fallback.
        self.0
            .publish(Err(storage_error(StorageErrorKind::Unavailable)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: REC-001, END-008
    #[test]
    fn checkpoint_completion_wakes_all_waiters_without_consuming_the_result() {
        let completion = Arc::new(CheckpointCompletion::default());
        assert!(completion.poll(false).is_none());
        let barrier = Arc::new(std::sync::Barrier::new(3));
        let readers = (0..2)
            .map(|_| {
                let completion = Arc::clone(&completion);
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait();
                    assert!(completion.poll(true).unwrap().is_ok());
                })
            })
            .collect::<Vec<_>>();
        barrier.wait();
        CheckpointPublisher(Arc::clone(&completion)).publish(Ok(()));
        for reader in readers {
            reader.join().unwrap();
        }
        assert!(completion.poll(false).unwrap().is_ok());
    }

    /// A source turn's wait off the lease ends at its deadline when the
    /// checkpoint is unfinished, and at once when it has finished, without
    /// consuming the result the installing poll reads.
    // req: REC-001, END-008
    #[test]
    fn a_bounded_wait_ends_at_its_deadline_or_at_completion() {
        let completion = Arc::new(CheckpointCompletion::default());
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(20);
        assert!(!completion.wait_until(deadline));
        assert!(std::time::Instant::now() >= deadline);
        assert!(completion.poll(false).is_none());
        CheckpointPublisher(Arc::clone(&completion)).publish(Ok(()));
        assert!(completion.wait_until(std::time::Instant::now()));
        assert!(completion.poll(false).unwrap().is_ok());
    }

    // req: REC-001, END-008
    #[test]
    fn abandoned_checkpoint_publisher_reports_failure_and_cannot_replace_success() {
        let completion = Arc::new(CheckpointCompletion::default());
        drop(CheckpointPublisher(Arc::clone(&completion)));
        assert!(completion.poll(true).unwrap().is_err());
        let completed = Arc::new(CheckpointCompletion::default());
        CheckpointPublisher(Arc::clone(&completed)).publish(Ok(()));
        drop(CheckpointPublisher(Arc::clone(&completed)));
        assert!(completed.poll(true).unwrap().is_ok());
    }
}
