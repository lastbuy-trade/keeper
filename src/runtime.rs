//! Discovery and supervised serial execution runtime.
use crate::{
    chain,
    config::Config,
    coordinator::StepResult,
    ledger::Ledger,
    monitor::{self, MonitorConfig, MonitorEvent},
    pipeline::ValidatedPolicy,
    reconcile,
    scheduler::{Candidate, EnqueueResult, Scheduler},
    transaction::ResourcePolicy,
};
use lastbuy_sdk::bonding_curve::CurveState;
use solana_pubkey::Pubkey;
use solana_rpc_client::{api::config::CommitmentConfig, nonblocking::rpc_client::RpcClient};
use solana_signer::Signer;
use std::{
    str::FromStr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::mpsc;

mod diagnostics;
use diagnostics::{error_class, should_defer};
mod execution;
use execution::{ExecutionCommand, ExecutionWorker};

const LOG_TARGET: &str = module_path!();

const CAPACITY: usize = 1024;
const SERIAL_CHANNEL_CAPACITY: usize = 1;
const PROBE_COMPUTE_UNIT_LIMIT: u32 = 1_400_000;
const PROBE_LOADED_ACCOUNTS_DATA_SIZE_LIMIT: u32 = 64 * 1024 * 1024;
const REPLAY_OVERLAP_SLOTS: u64 = 32;
const DISCOVERY_TICK_INTERVAL: Duration = Duration::from_secs(1);
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);
#[derive(Debug, thiserror::Error)]
pub enum RuntimeError {
    #[error("could not read the configured Solana keypair")]
    Keypair,
    #[error("RPC genesis lookup timed out")]
    GenesisTimeout,
    #[error("RPC genesis lookup failed")]
    GenesisRpc,
    #[error("could not open ledger: {0}")]
    Ledger(#[from] crate::ledger::LedgerError),
    #[error("signal handling failed: {0}")]
    Signal(#[from] std::io::Error),
    #[error("monitor task stopped unexpectedly")]
    MonitorStopped,
    #[error("monitor connection state closed")]
    MonitorConnectionClosed,
    #[error("execution task stopped unexpectedly")]
    ExecutionStopped,
    #[error("execution results closed")]
    ExecutionResultsClosed,
    #[error("RPC worker stopped unexpectedly")]
    RpcWorkerStopped,
}

/// Starts confirmed discovery and a serial execution/recovery lane.
pub async fn run(config: Config) -> Result<(), RuntimeError> {
    let mut terminate = termination_signal()?;
    let rpc_timeout = Duration::from_secs(config.advanced.rpc_timeout_seconds);
    let settlement_timeout = Duration::from_secs(config.advanced.settlement_timeout_seconds);
    let request_spacing = Duration::from_millis(config.advanced.gpa_request_spacing_ms);
    let recovery_poll = Duration::from_secs(config.advanced.pending_recovery_poll_seconds);
    let grpc_idle_timeout = Duration::from_secs(config.advanced.grpc_slot_idle_timeout_seconds);
    let retry_initial = Duration::from_secs(config.advanced.scheduler_retry_initial_seconds);
    let retry_max = Duration::from_secs(config.advanced.scheduler_retry_max_seconds);
    let rpc = Arc::new(RpcClient::new_with_commitment(
        config.rpc_url.clone(),
        CommitmentConfig::confirmed(),
    ));
    let payer = solana_keypair::read_keypair_file(&config.keypair_path)
        .map_err(|_| RuntimeError::Keypair)?;
    let genesis = tokio::time::timeout(rpc_timeout, rpc.get_genesis_hash())
        .await
        .map_err(|_| RuntimeError::GenesisTimeout)?
        .map_err(|_| RuntimeError::GenesisRpc)?;
    let ledger = Ledger::open(
        &config.state_dir,
        &genesis.to_string(),
        &payer.pubkey().to_string(),
    )?;
    let restored_exhausted = ledger
        .replay
        .exhausted_curves
        .iter()
        .filter_map(|curve| Pubkey::from_str(curve).ok())
        .collect::<Vec<_>>();
    let restored_successful = ledger
        .replay
        .successful_curves()
        .filter_map(|curve| Pubkey::from_str(curve).ok())
        .collect::<Vec<_>>();
    // The probe uses protocol resource ceilings; simulation sizes the final message.
    let policy = ValidatedPolicy {
        resources: ResourcePolicy {
            compute_unit_limit: PROBE_COMPUTE_UNIT_LIMIT,
            loaded_accounts_data_size_limit: PROBE_LOADED_ACCOUNTS_DATA_SIZE_LIMIT,
            priority_fee_lamports: config.priority_fee_lamports,
            max_priority_fee_lamports: config.max_priority_fee_lamports,
        },
        min_profit_lamports: i128::from(config.min_estimated_profit_lamports),
        max_compute_units: u64::from(PROBE_COMPUTE_UNIT_LIMIT),
        max_loaded_accounts_data_size: PROBE_LOADED_ACCOUNTS_DATA_SIZE_LIMIT,
        max_total_fee_lamports: u64::MAX,
        min_block_heights_remaining: 1,
    };
    let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
    let (commands, command_rx) = mpsc::channel::<ExecutionCommand>(SERIAL_CHANNEL_CAPACITY);
    let (results, result_rx) = mpsc::channel(SERIAL_CHANNEL_CAPACITY);
    let (terminal_tx, terminal_rx) = mpsc::unbounded_channel::<Pubkey>();
    let (lane_ready_tx, lane_ready_rx) = tokio::sync::watch::channel(false);
    let execution = tokio::spawn(
        ExecutionWorker {
            rpc: rpc.clone(),
            ledger,
            payer,
            policy,
            rpc_timeout,
            settlement_timeout,
            recovery_poll,
            cancel: cancel_rx,
            commands: command_rx,
            results,
            terminal: terminal_tx,
            lane_ready: lane_ready_tx,
        }
        .run(),
    );
    let (tx, rx) = mpsc::channel(CAPACITY);
    let (connection, connection_rx) = tokio::sync::watch::channel(false);
    let needed = Arc::new(AtomicBool::new(true));
    let monitor = tokio::spawn(monitor::run(
        MonitorConfig {
            endpoint: config.grpc_url.clone(),
            token: config.grpc_x_token.clone(),
            global_config: lastbuy_sdk::pda::derive_global_config().0.to_string(),
            idle_timeout: grpc_idle_timeout,
            replay_overlap: REPLAY_OVERLAP_SLOTS,
        },
        tx,
        connection,
        needed.clone(),
    ));
    let mut scheduler = Scheduler::new_with_failure_limit(
        CAPACITY,
        retry_initial,
        retry_max,
        config.max_curve_failures,
    );
    scheduler.restore_exhausted(restored_exhausted);
    for curve in restored_successful {
        scheduler.finalize_success(curve);
    }
    let interval = tokio::time::interval(DISCOVERY_TICK_INTERVAL);
    let next_periodic = Instant::now() + Duration::from_secs(config.gpa_interval_seconds);
    let next_scan = Instant::now();
    let work: Option<tokio::task::JoinHandle<WorkResult>> = None;
    let next_rpc = Instant::now();
    let discovery = DiscoveryState::new(scheduler, next_periodic, next_scan, next_rpc);
    RuntimeContext {
        config,
        rpc,
        rpc_timeout,
        request_spacing,
        cancel: cancel_tx,
        commands,
        results: result_rx,
        terminal: terminal_rx,
        lane_ready: lane_ready_rx,
        connection: connection_rx,
        events: rx,
        needed,
        monitor,
        execution,
        interval,
        work,
        discovery,
    }
    .supervise(&mut terminate)
    .await
}

struct RuntimeContext {
    config: Config,
    rpc: Arc<RpcClient>,
    rpc_timeout: Duration,
    request_spacing: Duration,
    cancel: tokio::sync::watch::Sender<bool>,
    commands: mpsc::Sender<ExecutionCommand>,
    results: mpsc::Receiver<(
        Candidate,
        Result<StepResult, crate::coordinator::CoordinatorError>,
    )>,
    terminal: mpsc::UnboundedReceiver<Pubkey>,
    lane_ready: tokio::sync::watch::Receiver<bool>,
    connection: tokio::sync::watch::Receiver<bool>,
    events: mpsc::Receiver<MonitorEvent>,
    needed: Arc<AtomicBool>,
    monitor: tokio::task::JoinHandle<()>,
    execution: tokio::task::JoinHandle<Result<(), crate::coordinator::CoordinatorError>>,
    interval: tokio::time::Interval,
    work: Option<tokio::task::JoinHandle<WorkResult>>,
    discovery: DiscoveryState,
}

impl RuntimeContext {
    async fn supervise(self, terminate: &mut TerminationSignal) -> Result<(), RuntimeError> {
        let Self {
            config,
            rpc,
            rpc_timeout,
            request_spacing,
            cancel,
            commands,
            mut results,
            mut terminal,
            mut lane_ready,
            mut connection,
            mut events,
            needed,
            mut monitor,
            mut execution,
            mut interval,
            mut work,
            mut discovery,
        } = self;
        let mut monitor_finished = false;
        let mut execution_finished = false;
        let outcome: Result<(), RuntimeError> = loop {
            tokio::select! {
                signal = tokio::signal::ctrl_c() => { break signal.map_err(Into::into); }
                _ = termination(terminate) => { break Ok(()); }
                _ = &mut monitor => { monitor_finished = true; break Err(RuntimeError::MonitorStopped); }
                _ = &mut execution => { execution_finished = true; break Err(RuntimeError::ExecutionStopped); }
                result = results.recv() => {
                    let Some(result) = result else { break Err(RuntimeError::ExecutionResultsClosed); };
                    let (item, outcome) = result;
                    discovery
                        .handle_execution_result(item, outcome, &commands, config.max_curve_failures)
                        .await;
                }
                Some(curve) = terminal.recv() => {
                    discovery.scheduler.finalize_success(curve);
                }
                changed = lane_ready.changed() => {
                    if changed.is_err() { break Err(RuntimeError::ExecutionStopped); }
                    let _ = lane_ready.borrow_and_update();
                }
                changed = connection.changed() => {
                    if changed.is_err() { break Err(RuntimeError::MonitorConnectionClosed); }
                    discovery.subscribed = *connection.borrow_and_update();
                    needed.store(true, Ordering::Release);
                }
                event = events.recv() => match event {
                    Some(event) => discovery.observe_event(event, work.is_some(), &needed),
                    None => break Err(RuntimeError::MonitorStopped),
                },
                result = async { match &mut work { Some(task) => Some(task.await), None => std::future::pending().await } } => {
                    work = None;
                    if !discovery.accept_scan_result(result, config.gpa_interval_seconds, &needed) {
                        break Err(RuntimeError::RpcWorkerStopped);
                    }
                }
                _ = interval.tick() => { if discovery.subscribed && Instant::now() >= discovery.next_periodic { needed.store(true, Ordering::Release); discovery.next_periodic = Instant::now() + Duration::from_secs(config.gpa_interval_seconds); } }
            }
            if discovery.scheduler.reconciliation_needed() && Instant::now() >= discovery.next_scan
            {
                needed.store(true, Ordering::Release);
            }
            // Dispatch queued candidates even while reconciliation is running or backing off.
            if let Some(item) = next_dispatch(&mut discovery.scheduler, &lane_ready, Instant::now())
                && commands
                    .try_send(ExecutionCommand::Candidate(item))
                    .is_err()
            {
                discovery.scheduler.defer(item.curve, Instant::now());
            }
            // Scan as soon as there is room, even if new candidates keep arriving.
            if work.is_none()
                && Instant::now() >= discovery.next_rpc
                && discovery.subscribed
                && Instant::now() >= discovery.next_scan
                && scan_has_capacity(discovery.scheduler.len())
                && needed.swap(false, Ordering::AcqRel)
            {
                let token = discovery.scheduler.reconciliation_token();
                let rpc = rpc.clone();
                let slot = discovery.last_slot;
                work = Some(tokio::spawn(async move {
                    WorkResult::Scan(
                        token,
                        reconcile::scan(&rpc, Some(slot), rpc_timeout, request_spacing).await,
                    )
                }));
            }
        };
        let _ = cancel.send(true);
        if let Some(task) = work {
            task.abort();
            let _ = task.await;
        }
        if !monitor_finished {
            monitor.abort();
            let _ = monitor.await;
        }
        if !execution_finished
            && tokio::time::timeout(SHUTDOWN_TIMEOUT, &mut execution)
                .await
                .is_err()
        {
            execution.abort();
            let _ = execution.await;
        }
        outcome
    }
}

fn next_dispatch(
    scheduler: &mut Scheduler,
    lane_ready: &tokio::sync::watch::Receiver<bool>,
    now: Instant,
) -> Option<Candidate> {
    (*lane_ready.borrow())
        .then(|| scheduler.next(now))
        .flatten()
}

async fn retry_candidate(
    scheduler: &mut Scheduler,
    commands: &mpsc::Sender<ExecutionCommand>,
    curve: Pubkey,
    now: Instant,
    max_failures: u8,
) {
    scheduler.retry(curve, now);
    if scheduler.exhausted(&curve) {
        log::warn!(
            "curve={curve} reached max_curve_failures={max_failures}; ignoring until manually removed from ledger"
        );
        let (persisted, result) = tokio::sync::oneshot::channel();
        let command = ExecutionCommand::Exhausted {
            curve: curve.to_string(),
            failures: max_failures,
            persisted,
        };
        if commands.send(command).await.is_err() {
            log::error!("could not queue exhausted curve ledger record for {curve}");
            return;
        }
        match result.await {
            Ok(Ok(())) => {
                log::info!("curve={curve} durably excluded after {max_failures} failures")
            }
            Ok(Err(_)) | Err(_) => log::error!("could not durably exclude exhausted curve={curve}"),
        }
    }
}

fn admit_stream(
    scheduler: &mut Scheduler,
    candidate: Candidate,
    scan_running: bool,
    needed: &AtomicBool,
) {
    let reserve =
        scan_running || needed.load(Ordering::Acquire) || scheduler.reconciliation_needed();
    if reserve && scheduler.len() >= CAPACITY - 1 && !scheduler.contains(&candidate.curve) {
        needed.store(true, Ordering::Release);
        return;
    }
    if matches!(
        scheduler.enqueue(candidate, Instant::now()),
        EnqueueResult::Deferred | EnqueueResult::Overflow
    ) {
        needed.store(true, Ordering::Release);
    }
}

fn scan_has_capacity(queued: usize) -> bool {
    queued < CAPACITY
}

enum WorkResult {
    Scan(
        u64,
        Result<[reconcile::Snapshot<CurveState>; 2], reconcile::ScanError>,
    ),
}

struct DiscoveryState {
    scheduler: Scheduler,
    next_periodic: Instant,
    next_scan: Instant,
    next_rpc: Instant,
    failures: u32,
    subscribed: bool,
    last_slot: u64,
}

impl DiscoveryState {
    fn new(
        scheduler: Scheduler,
        next_periodic: Instant,
        next_scan: Instant,
        next_rpc: Instant,
    ) -> Self {
        Self {
            scheduler,
            next_periodic,
            next_scan,
            next_rpc,
            failures: 0,
            subscribed: false,
            last_slot: 0,
        }
    }

    fn observe_event(&mut self, event: MonitorEvent, scan_running: bool, needed: &AtomicBool) {
        match event {
            MonitorEvent::Slot(slot) => self.last_slot = self.last_slot.max(slot),
            MonitorEvent::Account(update) => {
                self.last_slot = self.last_slot.max(update.slot);
                if let Some(account) = update.account
                    && let (Ok(key), Ok(owner)) = (
                        Pubkey::try_from(account.pubkey.as_slice()),
                        Pubkey::try_from(account.owner.as_slice()),
                    )
                    && key != lastbuy_sdk::pda::derive_global_config().0
                    && let Ok(curve) = chain::decode_curve(&key, &owner, &account.data)
                    && chain::eligible(&curve)
                {
                    admit_stream(
                        &mut self.scheduler,
                        Candidate {
                            curve: key,
                            mint: curve.mint,
                            slot: update.slot,
                            write_version: Some(account.write_version),
                        },
                        scan_running,
                        needed,
                    );
                }
            }
        }
    }

    async fn handle_execution_result(
        &mut self,
        item: Candidate,
        outcome: Result<StepResult, crate::coordinator::CoordinatorError>,
        commands: &mpsc::Sender<ExecutionCommand>,
        max_curve_failures: u8,
    ) {
        match outcome {
            Ok(StepResult::FinalizedSuccess) => {
                log::info!(
                    "curve={} already has finalized successful migration",
                    item.curve
                );
                self.scheduler.finalize_success(item.curve);
                self.scheduler.complete(item.curve, Instant::now());
            }
            Ok(StepResult::ObservedMigrated { slot }) => {
                log::info!(
                    "curve={} already migrated in confirmed snapshot slot={slot}",
                    item.curve
                );
                self.scheduler.complete(item.curve, Instant::now());
            }
            Ok(StepResult::Prepared {
                result,
                successful_curve,
            }) => {
                if let Some(curve) = successful_curve {
                    self.scheduler.finalize_success(curve);
                }
                log::info!("curve={} execution result={result:?}", item.curve);
                if matches!(result, crate::submission::RecoveryResult::Settled) {
                    self.scheduler.complete(item.curve, Instant::now());
                } else {
                    self.scheduler.defer(item.curve, Instant::now());
                }
            }
            Ok(StepResult::Recovery {
                result,
                successful_curve,
            }) => {
                log::info!("pending attempt recovery result={result:?}");
                if let Some(curve) = successful_curve {
                    self.scheduler.finalize_success(curve);
                }
                self.scheduler.release_for_retry(item.curve);
            }
            Err(error) if should_defer(&error) => {
                log::warn!(
                    "curve={} execution deferred: {}",
                    item.curve,
                    error_class(&error)
                );
                self.scheduler.defer(item.curve, Instant::now());
            }
            Err(error) => {
                log::warn!(
                    "curve={} execution failed: {}",
                    item.curve,
                    error_class(&error)
                );
                retry_candidate(
                    &mut self.scheduler,
                    commands,
                    item.curve,
                    Instant::now(),
                    max_curve_failures,
                )
                .await;
            }
        }
    }

    fn accept_scan_result(
        &mut self,
        result: Option<Result<WorkResult, tokio::task::JoinError>>,
        gpa_interval_seconds: u64,
        needed: &AtomicBool,
    ) -> bool {
        match result {
            Some(Ok(WorkResult::Scan(token, Ok(scans)))) => {
                self.failures = 0;
                // Coalesce stream hints for the configured interval after a successful scan.
                self.next_scan = Instant::now() + Duration::from_secs(gpa_interval_seconds);
                self.next_rpc = self.next_scan;
                let mut candidates: Vec<_> = scans
                    .into_iter()
                    .flat_map(|scan| {
                        scan.accounts
                            .into_iter()
                            .filter_map(move |(key, curve)| candidate(key, &curve, scan.slot))
                    })
                    .collect();
                candidates.sort_by_key(|candidate| candidate.curve);
                self.scheduler.scan_begin();
                let mut exhausted = true;
                for candidate in candidates {
                    if self.scheduler.scan_enqueue(candidate, Instant::now())
                        == EnqueueResult::Overflow
                    {
                        exhausted = false;
                        break;
                    }
                }
                self.scheduler.scan_finished(token, exhausted);
                log::info!(
                    "confirmed reconciliation completed; candidates={}, complete={exhausted}",
                    self.scheduler.len()
                );
                true
            }
            Some(Ok(WorkResult::Scan(_, Err(error)))) => {
                self.failures = self.failures.saturating_add(1);
                self.next_scan = Instant::now() + backoff(self.failures);
                self.next_rpc = self.next_scan;
                needed.store(true, Ordering::Release);
                log::warn!(
                    "confirmed reconciliation failed; class={:?}; retrying",
                    error.class()
                );
                true
            }
            _ => false,
        }
    }
}

fn backoff(failures: u32) -> Duration {
    let base = 2u64.saturating_pow(failures.min(5)).min(30);
    let jitter = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| u64::from(d.subsec_millis()) % 1000)
        .unwrap_or(0);
    Duration::from_secs(base) + Duration::from_millis(jitter)
}

fn candidate(key: Pubkey, curve: &CurveState, slot: u64) -> Option<Candidate> {
    chain::eligible(curve).then_some(Candidate {
        curve: key,
        mint: curve.mint,
        slot,
        write_version: None,
    })
}

#[cfg(unix)]
type TerminationSignal = tokio::signal::unix::Signal;
#[cfg(not(unix))]
type TerminationSignal = ();

#[cfg(unix)]
fn termination_signal() -> std::io::Result<tokio::signal::unix::Signal> {
    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
}

#[cfg(unix)]
async fn termination(signal: &mut tokio::signal::unix::Signal) {
    signal.recv().await;
}

#[cfg(not(unix))]
fn termination_signal() -> std::io::Result<()> {
    Ok(())
}

#[cfg(not(unix))]
async fn termination(_: &mut ()) {
    std::future::pending::<()>().await
}

#[cfg(test)]
mod tests {
    use super::diagnostics::simulation_rejection_class;
    use super::*;
    #[test]
    fn simulation_rejection_reports_safe_codes_without_program_logs() {
        use crate::{
            coordinator::CoordinatorError, executor::SimulationError, pipeline::PipelineError,
            submission::SubmissionError,
        };
        let error: solana_rpc_client::api::response::UiTransactionError =
            serde_json::from_str(r#"{"InstructionError":[2,{"Custom":6001}]}"#).unwrap();
        let rejection = || SimulationError::Rejected {
            error: error.clone(),
            logs: vec!["secret program output".into()],
        };
        let preparation = CoordinatorError::Preparation(PipelineError::Simulation(rejection()));
        let recovery = CoordinatorError::Recovery(SubmissionError::Simulation(rejection()));
        for diagnostic in [error_class(&preparation), error_class(&recovery)] {
            assert!(diagnostic.contains("instruction 2, Custom(6001)"));
            assert!(!diagnostic.contains("secret"));
        }
        let missing = solana_rpc_client::api::response::TransactionError::AccountNotFound.into();
        assert!(simulation_rejection_class("simulation", &missing).contains("AccountNotFound"));
    }

    #[test]
    fn same_curve_finalized_settlement_wait_does_not_count_as_failure() {
        let error = crate::coordinator::CoordinatorError::Preparation(
            crate::pipeline::PipelineError::Persistence(
                crate::submission::SubmissionError::CurvePendingOrComplete,
            ),
        );
        assert!(should_defer(&error));
    }

    #[test]
    fn reconciliation_can_resume_with_queued_candidates() {
        assert!(scan_has_capacity(1));
        assert!(scan_has_capacity(CAPACITY - 1));
        assert!(!scan_has_capacity(CAPACITY));
    }

    #[test]
    fn queued_candidate_dispatches_immediately_when_recovery_releases_lane() {
        let mut scheduler =
            Scheduler::new(CAPACITY, Duration::from_secs(2), Duration::from_secs(60));
        let now = Instant::now();
        let candidate = || Candidate {
            curve: Pubkey::new_unique(),
            mint: Pubkey::new_unique(),
            slot: 1,
            write_version: None,
        };
        let first = candidate();
        let waiting = candidate();
        assert_eq!(scheduler.enqueue(first, now), EnqueueResult::Added);
        assert_eq!(scheduler.enqueue(waiting, now), EnqueueResult::Added);
        assert_eq!(scheduler.next(now), Some(first));

        // A pending attempt releases its scheduler reservation but keeps the serial lane closed.
        scheduler.defer(first.curve, now);
        let (ready_tx, ready_rx) = tokio::sync::watch::channel(false);
        assert_eq!(next_dispatch(&mut scheduler, &ready_rx, now), None);

        // Finalized recovery signals readiness, and the waiter runs without a cooldown.
        ready_tx.send_replace(true);
        assert_eq!(next_dispatch(&mut scheduler, &ready_rx, now), Some(waiting));
    }

    #[test]
    fn recovery_preemption_preserves_candidate_readiness_and_position() {
        let mut scheduler =
            Scheduler::new(CAPACITY, Duration::from_secs(2), Duration::from_secs(60));
        let now = Instant::now();
        let first = Candidate {
            curve: Pubkey::new_unique(),
            mint: Pubkey::new_unique(),
            slot: 1,
            write_version: None,
        };
        let second = Candidate {
            curve: Pubkey::new_unique(),
            mint: Pubkey::new_unique(),
            slot: 1,
            write_version: None,
        };
        scheduler.enqueue(first, now);
        scheduler.enqueue(second, now);
        assert_eq!(scheduler.next(now), Some(first));
        assert!(scheduler.release_for_retry(first.curve));
        assert_eq!(scheduler.next(now), Some(first));
        assert_eq!(scheduler.next(now), None);
    }

    #[test]
    fn stream_saturation_reserves_space_for_scan_and_requests_rescan() {
        let mut scheduler =
            Scheduler::new(CAPACITY, Duration::from_secs(2), Duration::from_secs(60));
        let needed = AtomicBool::new(false);
        let make_candidate = || Candidate {
            curve: Pubkey::new_unique(),
            mint: Pubkey::new_unique(),
            slot: 1,
            write_version: Some(1),
        };
        for _ in 0..CAPACITY - 1 {
            admit_stream(&mut scheduler, make_candidate(), false, &needed);
        }
        admit_stream(&mut scheduler, make_candidate(), true, &needed);
        assert_eq!(scheduler.len(), CAPACITY - 1);
        assert!(needed.load(Ordering::Acquire));
        scheduler.scan_begin();
        assert_eq!(
            scheduler.scan_enqueue(make_candidate(), Instant::now()),
            EnqueueResult::Added
        );
        assert_eq!(scheduler.len(), CAPACITY);
    }

    #[test]
    fn reserved_stream_admission_does_not_evict_retrying_candidate() {
        let mut scheduler =
            Scheduler::new(CAPACITY, Duration::from_secs(2), Duration::from_secs(60));
        let needed = AtomicBool::new(false);
        let make = || Candidate {
            curve: Pubkey::new_unique(),
            mint: Pubkey::new_unique(),
            slot: 1,
            write_version: Some(1),
        };
        let first = make();
        assert_eq!(
            scheduler.enqueue(first, Instant::now()),
            EnqueueResult::Added
        );
        for _ in 1..CAPACITY {
            assert_eq!(
                scheduler.enqueue(make(), Instant::now()),
                EnqueueResult::Added
            );
        }
        assert_eq!(scheduler.next(Instant::now()), Some(first));
        scheduler.retry(first.curve, Instant::now());
        let incoming = make();
        needed.store(true, Ordering::Release);
        admit_stream(&mut scheduler, incoming, false, &needed);
        assert!(scheduler.contains(&first.curve));
        assert!(!scheduler.contains(&incoming.curve));
        assert_eq!(scheduler.len(), CAPACITY);
    }

    #[test]
    fn reservation_persists_between_pages_and_coalesces_active_updates() {
        let mut scheduler =
            Scheduler::new(CAPACITY, Duration::from_secs(2), Duration::from_secs(60));
        let needed = AtomicBool::new(false);
        let make_candidate = || Candidate {
            curve: Pubkey::new_unique(),
            mint: Pubkey::new_unique(),
            slot: 1,
            write_version: Some(1),
        };
        let first = make_candidate();
        admit_stream(&mut scheduler, first, false, &needed);
        for _ in 1..CAPACITY - 1 {
            admit_stream(&mut scheduler, make_candidate(), false, &needed);
        }
        assert_eq!(scheduler.next(Instant::now()), Some(first));
        needed.store(true, Ordering::Release); // Partial scan has ended; the next page is pending.
        let mut updated = first;
        updated.slot = 2;
        admit_stream(&mut scheduler, updated, false, &needed);
        admit_stream(&mut scheduler, make_candidate(), false, &needed);
        assert_eq!(scheduler.len(), CAPACITY - 1);
        assert!(scheduler.complete(first.curve, Instant::now()));
        assert_eq!(scheduler.len(), CAPACITY - 1); // Active update remains dirty and queued.
        scheduler.scan_begin();
        assert_eq!(
            scheduler.scan_enqueue(make_candidate(), Instant::now()),
            EnqueueResult::Added
        );
        assert_eq!(scheduler.len(), CAPACITY);
    }

    #[test]
    fn backoff_is_bounded_and_increases() {
        assert!(backoff(1) >= Duration::from_secs(2));
        assert!(backoff(4) >= Duration::from_secs(16));
        assert!(backoff(u32::MAX) < Duration::from_secs(31));
    }
}
