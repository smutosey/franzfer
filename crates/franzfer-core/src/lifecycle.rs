//! Pure transfer decisions. An effect is never evidence that it succeeded.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Phase {
    Discovered,
    ClaimIntent,
    Captured,
    Planned,
    Uploading,
    ObjectReady,
    Publishing,
    Published,
    WaitReceipts,
    Retained,
    Cleaned,
    Receiving,
    Verified,
    Ready,
    OutputIntent,
    Delivered,
    Archived,
    Rejected,
    Uncertain,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Event {
    Claim,
    SnapshotSynced,
    PlanSaved,
    BeginUpload,
    VersionChecked,
    BeginSend,
    BrokerAck,
    RequireReceipts,
    RetentionStarted,
    CleanupConfirmed,
    VerifiedBytes,
    FileSynced,
    PrepareOutput,
    Visible,
    ArchivedCopy,
    Reject,
    LostResult,
    RetryLater,
    IdConflict,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Action {
    Capture,
    Plan,
    Upload,
    Publish,
    StoreClaim,
    CheckPolicy,
    TrackReceipts,
    AwaitExpiry,
    SyncFile,
    QueueDelivery,
    QueueReceipt,
    PublishFile,
    Quarantine,
    Reconcile,
    Retry,
    VerifyObject,
}

#[derive(Debug, Eq, PartialEq)]
pub struct Decision {
    pub expected: Phase,
    pub next: Phase,
    pub actions: &'static [Action],
}

/// None denotes an illegal transition. Duplicates with the same identity are no-ops.
pub fn decide(expected: Phase, event: Event) -> Option<Decision> {
    use Action::*;
    use Event::*;
    use Phase::*;
    let (next, actions): (Phase, &'static [Action]) = match (expected, event) {
        (Discovered, Claim) => (ClaimIntent, &[Capture]),
        (ClaimIntent, SnapshotSynced) => (Captured, &[Plan]),
        (Captured, PlanSaved) => (Planned, &[]),
        (Planned, BeginUpload) => (Uploading, &[Upload]),
        (Uploading, VersionChecked) => (ObjectReady, &[StoreClaim]),
        (Planned | ObjectReady, BeginSend) => (Publishing, &[Publish]),
        (Publishing, BrokerAck) => (Published, &[CheckPolicy]),
        (Published, RequireReceipts) => (WaitReceipts, &[TrackReceipts]),
        (WaitReceipts | Published, RetentionStarted) => (Retained, &[AwaitExpiry]),
        (Retained, CleanupConfirmed) => (Cleaned, &[]),
        (Receiving, VerifiedBytes) => (Verified, &[SyncFile]),
        (Verified, FileSynced) => (Ready, &[QueueDelivery, QueueReceipt]),
        (Ready, PrepareOutput) => (OutputIntent, &[PublishFile]),
        (OutputIntent, Visible) => (Delivered, &[QueueReceipt]),
        (Delivered, ArchivedCopy) => (Archived, &[QueueReceipt]),
        (Receiving | Verified | Ready, Reject) => (Rejected, &[Quarantine, QueueReceipt]),
        (OutputIntent, LostResult) => (Uncertain, &[Reconcile, QueueReceipt]),
        (Uploading, LostResult) => (Uploading, &[VerifyObject]),
        (Publishing, LostResult) => (Publishing, &[Publish]),
        (ClaimIntent, LostResult) => (ClaimIntent, &[Reconcile]),
        (_, IdConflict) => (expected, &[Quarantine, Reconcile]),
        (Published | WaitReceipts | Retained | Cleaned, BrokerAck)
        | (Delivered | Archived, Visible)
        | (Ready | OutputIntent | Delivered | Archived, FileSynced)
        | (Archived, ArchivedCopy) => (expected, &[]),
        (
            ClaimIntent | Captured | Planned | Uploading | ObjectReady | Publishing | Receiving
            | Verified | Ready | Delivered | Retained,
            RetryLater,
        ) => (expected, &[Retry]),
        _ => return None,
    };
    Some(Decision {
        expected,
        next,
        actions,
    })
}

#[cfg(test)]
mod r3_01 {
    use super::*;
    use Event::*;
    use Phase::*;
    fn walk(mut state: Phase, events: &[Event]) -> Phase {
        for &event in events {
            let d = decide(state, event).unwrap();
            assert_eq!(d.expected, state);
            state = d.next;
        }
        state
    }

    #[test]
    fn publisher() {
        let p = walk(Discovered, &[Claim, SnapshotSynced, PlanSaved]);
        for s in [p, walk(p, &[BeginUpload, VersionChecked])] {
            assert_eq!(
                walk(
                    s,
                    &[
                        BeginSend,
                        LostResult,
                        BrokerAck,
                        BrokerAck,
                        RequireReceipts,
                        RetentionStarted,
                        CleanupConfirmed
                    ]
                ),
                Cleaned
            );
        }
        assert_eq!(
            decide(Uploading, LostResult).unwrap().actions,
            [Action::VerifyObject]
        );
    }

    #[test]
    fn recipient() {
        assert!(decide(Receiving, FileSynced).is_none());
        let p = walk(Receiving, &[VerifiedBytes, FileSynced, PrepareOutput]);
        assert_eq!(walk(p, &[LostResult]), Uncertain);
        assert!(decide(Uncertain, RetryLater).is_none());
        assert_eq!(walk(p, &[Visible, Visible, ArchivedCopy]), Archived);
        assert!(decide(Delivered, Reject).is_none());
        assert!(decide(Delivered, Visible).unwrap().actions.is_empty());
    }

    #[test]
    fn kafka_effects_require_their_own_confirmation() {
        use Action::*;
        assert_eq!(decide(Planned, BeginSend).unwrap().actions, [Publish]);
        assert!(decide(Planned, BrokerAck).is_none());
        assert_eq!(decide(Publishing, LostResult).unwrap().actions, [Publish]);
        assert!(decide(Published, BrokerAck).unwrap().actions.is_empty());
        assert_eq!(
            decide(Receiving, VerifiedBytes).unwrap().actions,
            [SyncFile]
        );
        assert!(decide(Verified, PrepareOutput).is_none());
        assert_eq!(
            decide(Verified, FileSynced).unwrap().actions,
            [QueueDelivery, QueueReceipt]
        );
        assert_eq!(decide(Ready, PrepareOutput).unwrap().actions, [PublishFile]);
        assert!(decide(OutputIntent, RetryLater).is_none());
        assert_eq!(
            decide(OutputIntent, LostResult).unwrap().actions,
            [Reconcile, QueueReceipt]
        );
        for phase in [
            Receiving,
            Ready,
            OutputIntent,
            Delivered,
            Archived,
            Uncertain,
        ] {
            let conflict = decide(phase, IdConflict).unwrap();
            assert_eq!(conflict.next, phase);
            assert_eq!(conflict.actions, [Quarantine, Reconcile]);
        }
    }
}
