use crate::{
    accounting::AccountingError,
    coordinator::{
        CoordinatorError,
        CoordinatorError::{Preparation, Recovery},
    },
    executor::SimulationError,
    pipeline::PipelineError,
    reconcile,
    submission::SubmissionError,
};
use solana_rpc_client::api::{
    client_error::{Error as RpcError, ErrorKind},
    request::RpcError as RequestRpcError,
    response::{TransactionError, UiTransactionError},
};

pub(super) fn should_defer(error: &CoordinatorError) -> bool {
    match error {
        Preparation(PipelineError::Rpc(error))
        | Recovery(SubmissionError::Rpc(error))
        | Preparation(PipelineError::Simulation(SimulationError::Rpc(error)))
        | Recovery(SubmissionError::Simulation(SimulationError::Rpc(error))) => {
            error.get_transaction_error().is_none_or(|error| {
                error == solana_rpc_client::api::response::TransactionError::BlockhashNotFound
            })
        }
        Preparation(PipelineError::Persistence(SubmissionError::CurvePendingOrComplete))
        | Preparation(
            PipelineError::Timeout
            | PipelineError::StaleContext
            | PipelineError::NearExpiry
            | PipelineError::MissingAccount(_)
            | PipelineError::InvalidAccountData(_),
        )
        | Recovery(
            SubmissionError::Timeout
            | SubmissionError::PendingAttempt
            | SubmissionError::CurvePendingOrComplete,
        )
        | Preparation(PipelineError::Simulation(
            SimulationError::Timeout | SimulationError::StaleContext,
        ))
        | Recovery(SubmissionError::Simulation(
            SimulationError::Timeout | SimulationError::StaleContext,
        )) => true,
        Preparation(PipelineError::Simulation(SimulationError::Rejected { error, .. }))
        | Recovery(SubmissionError::Simulation(SimulationError::Rejected { error, .. })) => {
            solana_rpc_client::api::response::TransactionError::from(error.clone())
                == solana_rpc_client::api::response::TransactionError::BlockhashNotFound
        }
        _ => false,
    }
}

fn rpc_diagnostic(error: &RpcError) -> String {
    let (method, class) = match error.kind() {
        ErrorKind::Custom(message) if message == "Invalid blockhash" => {
            return "RPC getFeeForMessage: blockhash unavailable".into();
        }
        _ => (error.request(), reconcile::classify_rpc(error)),
    };
    let mut diagnostic = match method {
        Some(method) => format!("RPC {method} {class:?}"),
        None => format!("RPC {class:?}"),
    };
    if let Some(transaction_error) = error.get_transaction_error() {
        return simulation_rejection_class(&diagnostic, &transaction_error.into());
    }
    match error.kind() {
        ErrorKind::RpcError(RequestRpcError::RpcResponseError { code, .. }) => {
            diagnostic.push_str(&format!(" (JSON-RPC code {code})"));
        }
        ErrorKind::Reqwest(error) => {
            if let Some(status) = error.status() {
                diagnostic.push_str(&format!(" (HTTP {})", status.as_u16()));
            }
        }
        _ => {}
    }
    diagnostic
}

pub(super) fn error_class(error: &CoordinatorError) -> String {
    match error {
        CoordinatorError::MissingPolicy => "missing execution policy".into(),
        CoordinatorError::Cancelled => "cancelled".into(),
        CoordinatorError::Preparation(error) => preparation_error_class(error),
        CoordinatorError::Recovery(error) => submission_error_class(error),
    }
}

fn preparation_error_class(error: &PipelineError) -> String {
    match error {
        PipelineError::Timeout => "preparation RPC timeout".into(),
        PipelineError::WrongCluster => "ledger and RPC cluster mismatch".into(),
        PipelineError::WrongPayer => "ledger and payer mismatch".into(),
        PipelineError::MissingAccount(account) => format!("required {account} account missing"),
        PipelineError::InvalidAccountData(account) => {
            format!("invalid RPC account data: {account}")
        }
        PipelineError::StaleContext => "RPC context is stale".into(),
        PipelineError::AlreadyMigrated(_) => "curve already migrated".into(),
        PipelineError::FeeBounds => "quoted fee exceeds policy".into(),
        PipelineError::NearExpiry => "blockhash near expiry".into(),
        PipelineError::ResourceBounds => "simulation exceeds resource policy".into(),
        PipelineError::Simulation(SimulationError::BelowMinimum { .. }) => {
            "simulated profit below minimum".into()
        }
        PipelineError::Simulation(SimulationError::MissingBalances) => {
            "simulation balance data unavailable".into()
        }
        PipelineError::Rpc(error) | PipelineError::Simulation(SimulationError::Rpc(error)) => {
            rpc_diagnostic(error)
        }
        PipelineError::Simulation(SimulationError::Rejected { error, .. }) => {
            simulation_rejection_class("simulation", error)
        }
        PipelineError::Simulation(_) => "simulation failed".into(),
        PipelineError::Curve(_) => "invalid curve".into(),
        PipelineError::GlobalConfig => "invalid global configuration".into(),
        PipelineError::MissingPolicy | PipelineError::InvalidPolicy => {
            "invalid execution policy".into()
        }
        PipelineError::Build(_) | PipelineError::Serialize => {
            "transaction construction failed".into()
        }
        PipelineError::Persistence(error) => submission_error_class(error),
    }
}

fn submission_error_class(error: &SubmissionError) -> String {
    match error {
        SubmissionError::Ledger(_) => "ledger operation failed",
        SubmissionError::Rpc(error) | SubmissionError::Simulation(SimulationError::Rpc(error)) => {
            return rpc_diagnostic(error);
        }
        SubmissionError::Simulation(SimulationError::Rejected { error, .. }) => {
            return simulation_rejection_class("send-time simulation", error);
        }
        SubmissionError::Timeout => "recovery RPC timeout",
        SubmissionError::InvalidAttempt => "invalid journaled attempt",
        SubmissionError::WrongCluster => "ledger and RPC cluster mismatch",
        SubmissionError::PendingAttempt => "another attempt remains unresolved",
        SubmissionError::CurvePendingOrComplete => "curve pending settlement or already complete",
        SubmissionError::Accounting(AccountingError::RpcUnavailable) => {
            "finalized transaction RPC unavailable"
        }
        SubmissionError::Accounting(AccountingError::InvalidEvidence) => {
            "finalized transaction evidence invalid"
        }
        SubmissionError::Accounting(_) => "finalized accounting failed",
        SubmissionError::Simulation(SimulationError::BelowMinimum { .. }) => {
            "send-time profit below minimum"
        }
        SubmissionError::Simulation(SimulationError::MissingBalances) => {
            "simulation balance data unavailable"
        }
        SubmissionError::Simulation(_) => "send-time simulation failed",
        SubmissionError::ResourceBounds => "send-time resources exceed policy",
        SubmissionError::FeeBounds => "send-time fee exceeds policy",
    }
    .into()
}

// Only emit enum identifiers and numeric custom codes, never untrusted logs or text.
pub(super) fn simulation_rejection_class(phase: &str, error: &UiTransactionError) -> String {
    let error = TransactionError::from(error.clone());
    match error {
        TransactionError::InstructionError(index, error) => {
            let code = format!("{error:?}");
            let safe = code.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
                || code
                    .strip_prefix("Custom(")
                    .and_then(|s| s.strip_suffix(')'))
                    .is_some_and(|n| !n.is_empty() && n.bytes().all(|c| c.is_ascii_digit()));
            if safe {
                format!("{phase} rejected: instruction {index}, {code}")
            } else {
                format!("{phase} rejected: instruction {index} failed")
            }
        }
        error => {
            let code = format!("{error:?}");
            if code.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_') {
                format!("{phase} rejected: {code}")
            } else {
                format!("{phase} rejected: transaction error")
            }
        }
    }
}
