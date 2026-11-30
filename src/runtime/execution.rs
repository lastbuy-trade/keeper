use crate::{
    coordinator::{Coordinator, CoordinatorError, StepResult},
    ledger::{Ledger, LedgerError},
    pipeline::ValidatedPolicy,
    scheduler::Candidate,
    submission::SettlementResponse,
};
use solana_keypair::Keypair;
use solana_pubkey::Pubkey;
use solana_rpc_client::nonblocking::rpc_client::RpcClient;
use std::{sync::Arc, time::Duration};
use tokio::sync::{mpsc, watch};

use super::{LOG_TARGET, error_class};

const SETTLEMENT_CHANNEL_CAPACITY: usize = 1;

pub(super) enum ExecutionCommand {
    Candidate(Candidate),
    Exhausted {
        curve: String,
        failures: u8,
        persisted: tokio::sync::oneshot::Sender<Result<(), LedgerError>>,
    },
}

pub(super) struct ExecutionWorker {
    pub(super) rpc: Arc<RpcClient>,
    pub(super) ledger: Ledger,
    pub(super) payer: Keypair,
    pub(super) policy: ValidatedPolicy,
    pub(super) rpc_timeout: Duration,
    pub(super) settlement_timeout: Duration,
    pub(super) recovery_poll: Duration,
    pub(super) cancel: watch::Receiver<bool>,
    pub(super) commands: mpsc::Receiver<ExecutionCommand>,
    pub(super) results: mpsc::Sender<(Candidate, Result<StepResult, CoordinatorError>)>,
    pub(super) terminal: mpsc::UnboundedSender<Pubkey>,
    pub(super) lane_ready: watch::Sender<bool>,
}

impl ExecutionWorker {
    pub(super) async fn run(self) -> Result<(), CoordinatorError> {
        let Self {
            rpc,
            mut ledger,
            payer,
            policy,
            rpc_timeout,
            settlement_timeout,
            recovery_poll,
            mut cancel,
            mut commands,
            results,
            terminal,
            lane_ready,
        } = self;
        let mut coordinator =
            Coordinator::new(&rpc, &mut ledger, &payer, Some(policy), rpc_timeout)?;
        lane_ready.send_replace(coordinator.execution_lane_available());
        let mut settlement = SettlementWorker::new(rpc.clone(), settlement_timeout);
        let mut recovery = tokio::time::interval(recovery_poll);
        recovery.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            if *cancel.borrow() {
                break;
            }
            tokio::select! {
                changed = cancel.changed() => { if changed.is_err() || *cancel.borrow() { break; } }
                _ = recovery.tick() => {
                    settlement.tick(&mut coordinator).await;
                    recover_pending(&mut coordinator, &mut cancel, &terminal, &lane_ready).await;
                }
                Some(response) = settlement.responses.recv() => settlement.apply(
                    &mut coordinator, response, &terminal, &lane_ready,
                ).await,
                item = commands.recv() => {
                    let Some(item) = item else { break };
                    match item {
                        ExecutionCommand::Candidate(item) => {
                            let outcome = coordinator.step(item, &mut cancel).await;
                            lane_ready.send_replace(coordinator.execution_lane_available());
                            tokio::select! {
                                _ = cancel.changed() => break,
                                sent = results.send((item, outcome)) => if sent.is_err() { break; },
                            }
                        }
                        ExecutionCommand::Exhausted { curve, failures, persisted } => {
                            let result = coordinator.mark_curve_exhausted(curve, failures);
                            let _ = persisted.send(result);
                        }
                    }
                }
            }
        }
        settlement.stop().await;
        Ok(())
    }
}

struct SettlementWorker {
    rpc: Arc<RpcClient>,
    timeout: Duration,
    sender: mpsc::Sender<SettlementResponse>,
    responses: mpsc::Receiver<SettlementResponse>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl SettlementWorker {
    fn new(rpc: Arc<RpcClient>, timeout: Duration) -> Self {
        let (sender, responses) = mpsc::channel(SETTLEMENT_CHANNEL_CAPACITY);
        Self {
            rpc,
            timeout,
            sender,
            responses,
            task: None,
        }
    }

    async fn tick(&mut self, coordinator: &mut Coordinator<'_>) {
        if self.task.as_ref().is_some_and(|task| task.is_finished())
            && self.responses.is_empty()
            && let Some(task) = self.task.take()
            && task.await.is_err()
        {
            log::warn!(target: LOG_TARGET, "finalized accounting worker stopped unexpectedly");
        }
        if self.task.is_none()
            && let Some(job) = coordinator.next_settlement_job()
        {
            let rpc = self.rpc.clone();
            let tx = self.sender.clone();
            let timeout = self.timeout;
            self.task = Some(tokio::spawn(async move {
                let response = crate::submission::fetch_settlement(&rpc, job, timeout).await;
                let _ = tx.send(response).await;
            }));
        }
    }

    async fn apply(
        &mut self,
        coordinator: &mut Coordinator<'_>,
        response: SettlementResponse,
        terminal: &mpsc::UnboundedSender<Pubkey>,
        lane_ready: &watch::Sender<bool>,
    ) {
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
        let signature = response.job.attempt.signature.clone();
        if let Err(error) = coordinator.apply_settlement(response) {
            log::warn!(target: LOG_TARGET, "finalized accounting recovery failed: {}", error_class(&error));
        }
        if let Some(curve) = coordinator.successful_curve_for_signature(&signature) {
            let _ = terminal.send(curve);
        }
        lane_ready.send_replace(coordinator.execution_lane_available());
    }

    async fn stop(mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
    }
}

async fn recover_pending(
    coordinator: &mut Coordinator<'_>,
    cancel: &mut watch::Receiver<bool>,
    terminal: &mpsc::UnboundedSender<Pubkey>,
    lane_ready: &watch::Sender<bool>,
) {
    match coordinator.recover_pending(cancel).await {
        Ok(Some((signature, _))) => {
            if let Some(curve) = coordinator.successful_curve_for_signature(&signature) {
                let _ = terminal.send(curve);
            }
        }
        Ok(None) => {}
        Err(error) => {
            log::warn!(target: LOG_TARGET, "pending attempt recovery failed: {}", error_class(&error))
        }
    }
    lane_ready.send_replace(coordinator.execution_lane_available());
}
