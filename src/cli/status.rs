//! Human-readable and machine-readable views of the same master snapshot.
use crate::process::{
    MasterState, ReloadMode, ReloadResult, RuntimeStatus, WorkerState, WorkerStatus,
};
use std::io::{self, Write};

pub(super) fn print(snapshot: &RuntimeStatus, json: bool) -> io::Result<()> {
    let mut out = io::BufWriter::new(io::stdout().lock());
    if json {
        serde_json::to_writer_pretty(&mut out, snapshot)?;
        writeln!(out)?;
    } else {
        summary(&mut out, snapshot)?;
        writeln!(out)?;
        workers(&mut out, &snapshot.workers)?;
    }
    out.flush()
}

fn numbers(values: &[impl ToString]) -> String {
    if values.is_empty() {
        return "-".into();
    }
    values
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}

fn command(mode: ReloadMode) -> &'static str {
    match mode {
        ReloadMode::Force => "reload",
        ReloadMode::IfChanged => "reload-if-changed",
    }
}

fn summary(out: &mut impl Write, snapshot: &RuntimeStatus) -> io::Result<()> {
    let state = match snapshot.state {
        MasterState::Starting => "starting",
        MasterState::Running => "running",
        MasterState::Stopping => "stopping",
    };
    writeln!(out, "Master PID            {}", snapshot.master_pid)?;
    writeln!(out, "State                 {state}")?;
    writeln!(
        out,
        "Active generation     {}",
        numbers(snapshot.active_generation.as_slice())
    )?;
    writeln!(
        out,
        "Pending generation    {}",
        numbers(snapshot.pending_generation.as_slice())
    )?;
    writeln!(
        out,
        "Draining generations  {}",
        numbers(&snapshot.draining_generations)
    )?;
    writeln!(out, "Configured workers    {}", snapshot.configured_workers)?;
    writeln!(
        out,
        "Restarting slots      {}",
        numbers(&snapshot.restarting_slots)
    )?;
    writeln!(
        out,
        "Reload in progress    {}",
        snapshot.reload_in_progress.map_or("-", command)
    )?;

    if let Some(udp) = &snapshot.managed_udp {
        writeln!(
            out,
            "Managed UDP           {:?}, serving={}, parked={}, registered={}, releasing={}, partitions={}/{}, reinstalled={}, expired_parked={}, losses={}, loss_rollbacks={}, duplicates={}, stop_timeouts={}, registry_reconnects={}, partition_repairs={}",
            udp.phase,
            udp.serving_readers,
            udp.parked_readers,
            udp.registered_sessions,
            udp.pending_releases,
            udp.serving_partitions,
            udp.expected_partitions,
            udp.reinstalled_readers,
            udp.expired_parked_sessions,
            udp.detected_losses,
            udp.loss_rollbacks,
            udp.duplicate_registrations,
            udp.stop_timeouts,
            udp.registry_reconnects,
            udp.partition_repairs
        )?;
    }
    let Some(last) = &snapshot.last_reload else {
        return writeln!(out, "Last reload           -");
    };
    let result = match last.result {
        ReloadResult::Success => "success",
        ReloadResult::Degraded => "degraded",
        ReloadResult::Skipped => "skipped",
        ReloadResult::Rejected => "rejected",
        ReloadResult::RolledBack => "rolled_back",
        ReloadResult::Cancelled => "cancelled",
    };
    write!(
        out,
        "Last reload           {result} (#{}, {}",
        last.sequence,
        command(last.command)
    )?;
    if let Some(generation) = last.generation {
        write!(out, ", generation {generation}")?;
    }
    writeln!(out, ")")?;
    writeln!(
        out,
        "Completed at          {}",
        crate::logging::utc_timestamp(last.completed_at_unix_ms.into())
    )?;
    if let Some(reason) = &last.reason {
        writeln!(out, "Reason                {reason}")?;
    }
    Ok(())
}

fn workers(out: &mut impl Write, workers: &[WorkerStatus]) -> io::Result<()> {
    if workers.is_empty() {
        return writeln!(out, "No workers");
    }
    let header = [
        "SLOT",
        "PID",
        "GENERATION",
        "INCARNATION",
        "STATE",
        "QUIESCED",
    ];
    let mut widths = header.map(str::len);
    let mut rows = Vec::with_capacity(workers.len());
    for worker in workers {
        let id = &worker.identity;
        let state = match worker.state {
            WorkerState::Starting => "starting",
            WorkerState::Ready => "ready",
            WorkerState::Activated => "activated",
            WorkerState::Active => "active",
            WorkerState::Draining => "draining",
            WorkerState::Terminating => "terminating",
            WorkerState::Exiting => "exiting",
            WorkerState::Failed => "failed",
        };
        let row = [
            id.slot.to_string(),
            id.pid.to_string(),
            id.generation.to_string(),
            id.incarnation.to_string(),
            state.into(),
            if worker.quiesced { "yes" } else { "no" }.into(),
        ];
        for (width, cell) in widths.iter_mut().zip(&row) {
            *width = (*width).max(cell.len());
        }
        rows.push(row);
    }

    let [slot, pid, generation, incarnation, state, _] = widths;
    let mut write_row = |[s, p, g, i, st, q]: [&str; 6]| {
        writeln!(
            out,
            "{s:>slot$}  {p:>pid$}  {g:>generation$}  {i:>incarnation$}  {st:<state$}  {q}"
        )
    };
    write_row(header)?;
    let rule = widths.map(|width| "-".repeat(width));
    write_row(rule.each_ref().map(String::as_str))?;
    for row in &rows {
        write_row(row.each_ref().map(String::as_str))?;
    }
    Ok(())
}
