#![forbid(unsafe_code)]
//! The two storage capacity refusals (`ADR-0420` decision 8) keep their exact
//! wire identity on both public error envelopes, and neither decodes as
//! `StorageUnavailable`.
// req: TXN-042
use riffdb_errors::{ApplicationError, ApplicationErrorContext, ApplicationOperation, PublicError};
use riffdb_proto::{
    app::v1 as app_v1, application_error_from_proto, application_error_to_proto,
    public_error_from_proto, public_error_to_proto, v1,
};

#[test]
fn storage_capacity_refusals_keep_exact_wire_identity() {
    for (refusal, kind, code, application_code, recovery) in [
        (
            PublicError::overloaded(),
            v1::PublicErrorKind::Overloaded,
            "overloaded",
            app_v1::ApplicationErrorCode::Overloaded,
            v1::RecoveryAction::Retry,
        ),
        (
            PublicError::storage_capacity_exhausted(),
            v1::PublicErrorKind::StorageCapacityExhausted,
            "storage_capacity_exhausted",
            app_v1::ApplicationErrorCode::StorageCapacityExhausted,
            v1::RecoveryAction::ContactOperator,
        ),
    ] {
        let wire = public_error_to_proto(&refusal);
        assert_eq!(wire.kind, kind as i32);
        assert_eq!(wire.code, code);
        assert_eq!(wire.recovery_action, recovery as i32);
        assert_eq!(public_error_from_proto(&wire).unwrap(), refusal);
        let mut unavailable = wire.clone();
        unavailable.code = "storage_unavailable".into();
        assert!(public_error_from_proto(&unavailable).is_err());
        let mut other = wire.clone();
        other.kind = v1::PublicErrorKind::StorageUnavailable as i32;
        assert!(public_error_from_proto(&other).is_err());

        let application = ApplicationError::from_public_error(
            &refusal,
            ApplicationOperation::ExecuteCommand,
            ApplicationErrorContext::empty(),
        );
        let wire = application_error_to_proto(&application);
        assert_eq!(wire.code, application_code as i32);
        assert_eq!(application_error_from_proto(&wire).unwrap(), application);
        let mut other = wire.clone();
        other.code = app_v1::ApplicationErrorCode::StorageUnavailable as i32;
        assert!(application_error_from_proto(&other).is_err());
    }
    // The additive members keep their accepted wire numbers.
    assert_eq!(v1::PublicErrorKind::StorageCapacityExhausted as i32, 15);
    assert_eq!(
        app_v1::ApplicationErrorCode::StorageCapacityExhausted as i32,
        28
    );
    assert_eq!(
        app_v1::ApplicationFixCode::FreeStorageOrRetainLess as i32,
        11
    );
}
