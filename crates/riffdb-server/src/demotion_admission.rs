//! Bounded, graph-independent handoff to the exclusive daemon demotion owner (`ADR-0353`).

use std::sync::Arc;

use riffdb_service::{
    DemotePrimaryToFollowerResult, PortAdmissionError, PortCompletionSender, PortReceipt,
    PrimaryDemotionCoordinatorPort, PrimaryDemotionPortError, PrimaryDemotionSubmission,
    port_completion_channel,
};
use tokio::sync::mpsc;

pub(crate) type DemotionCompletion =
    PortCompletionSender<DemotePrimaryToFollowerResult, PrimaryDemotionPortError>;

/// Contains only a bounded sender; it cannot keep a reader or retiring graph alive.
pub(crate) struct DemotionController {
    sender: mpsc::Sender<DemotionTrigger>,
}

impl DemotionController {
    pub(crate) fn channel() -> (Arc<Self>, mpsc::Receiver<DemotionTrigger>) {
        let (sender, receiver) = mpsc::channel(1);
        (Arc::new(Self { sender }), receiver)
    }
}

impl PrimaryDemotionCoordinatorPort for DemotionController {
    fn submit(
        &self,
        submission: PrimaryDemotionSubmission,
    ) -> Result<
        PortReceipt<DemotePrimaryToFollowerResult, PrimaryDemotionPortError>,
        PortAdmissionError,
    > {
        let permit = self.sender.try_reserve().map_err(|error| match error {
            mpsc::error::TrySendError::Full(_) => PortAdmissionError::Unavailable,
            mpsc::error::TrySendError::Closed(_) => PortAdmissionError::Stopped,
        })?;
        let (completion, receipt) = port_completion_channel();
        permit.send(DemotionTrigger {
            submission: Box::new(submission),
            completion,
        });
        Ok(receipt)
    }
}

pub(crate) struct DemotionTrigger {
    pub(crate) submission: Box<PrimaryDemotionSubmission>,
    pub(crate) completion: DemotionCompletion,
}
