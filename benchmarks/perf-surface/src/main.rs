#![forbid(unsafe_code)]

//! Attributes per-write cost to one contract mechanism at a time.

use std::path::PathBuf;

use riffdb_perf_surface::daemon::riffdbd_binary;
use riffdb_perf_surface::measure::{VariantMeasurement, measure_variant_with};
use riffdb_perf_surface::{
    EMITTING_VARIANT, ORDERED_VARIANT, OUTBOX_VARIANT, contract_source, variants,
};

fn main() -> std::process::ExitCode {
    let documents: u64 = std::env::var("PERF_SURFACE_DOCUMENTS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(2_000);
    let concurrency: usize = std::env::var("PERF_SURFACE_CONCURRENCY")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(1);

    let Some(binary) = riffdbd_binary() else {
        eprintln!(
            "no riffdbd binary: build it with `cargo build --release --bin riffdbd` \
             or set RIFFDB_PERF_SURFACE_RIFFDBD_BIN"
        );
        return std::process::ExitCode::FAILURE;
    };

    let root = std::env::var("PERF_SURFACE_RUN_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| std::env::temp_dir().join("perf-surface-run"));
    let _ = std::fs::remove_dir_all(&root);

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("runtime: {error}");
            return std::process::ExitCode::FAILURE;
        }
    };

    // An optional comma-separated subset, for example `base` for a
    // before/after comparison of one binary against another.
    let selected: Option<Vec<String>> = std::env::var("PERF_SURFACE_VARIANTS").ok().map(|names| {
        names
            .split(',')
            .map(|name| name.trim().to_owned())
            .collect()
    });

    let mut measurements = Vec::new();
    for (name, mechanisms) in variants() {
        if selected
            .as_ref()
            .is_some_and(|selected| !selected.contains(&name))
        {
            continue;
        }
        let run_dir = root.join(&name);
        let source = contract_source(&mechanisms);
        match runtime.block_on(measure_variant_with(
            &binary,
            &run_dir,
            &name,
            &source,
            documents,
            concurrency,
            name == OUTBOX_VARIANT || name == ORDERED_VARIANT || name == EMITTING_VARIANT,
            name == OUTBOX_VARIANT || name == EMITTING_VARIANT,
            name == OUTBOX_VARIANT,
        )) {
            Ok(measurement) => {
                report_row(&measurement);
                measurements.push(measurement);
            }
            Err(error) => {
                eprintln!("variant {name} failed: {error}");
                return std::process::ExitCode::FAILURE;
            }
        }
        // `PERF_SURFACE_KEEP_RUN=1` keeps the closed store, so a sustained
        // run can be reopened afterwards to time readiness against history.
        if std::env::var("PERF_SURFACE_KEEP_RUN").as_deref() != Ok("1") {
            let _ = std::fs::remove_dir_all(&run_dir);
        }
    }

    report_deltas(&measurements);
    std::process::ExitCode::SUCCESS
}

fn report_row(measurement: &VariantMeasurement) {
    if let Some(census) = &measurement.frame_census {
        println!("perf-surface {name} {census}", name = measurement.name);
    }
    println!(
        "perf-surface {name} documents={documents} clients={clients} \
         docs_per_s={rate:.0} \
         drain_ms={drain:.0} \
         commits={commits} docs_per_commit={batch:.1} \
         frame_bytes_per_doc={frame:.1} \
         segment_bytes_per_doc={segment:.1} \
         writer_busy_us_per_doc={busy:.1} \
         rotations={rotations} \
         rotation_waits={waits} \
         checkpoint_rotation_waits={checkpoint_waits} \
         first_deploy_ms={deploy:.0} lifecycle_ms={lifecycle:.0} \
         in_place_on_demand={in_place} \
         outbox_drains={drains} \
         emitted={emitted} \
         write_p50_ms={p50:.2} write_p99_ms={p99:.2} write_max_ms={max:.1} \
         commit_us_per_doc={commit:.1} \
         final_apply_us_per_doc={apply:.1}{outbox}",
        name = measurement.name,
        documents = measurement.documents,
        clients = measurement.concurrency,
        rate = measurement.documents_per_second(),
        drain = measurement.drain.as_secs_f64() * 1000.0,
        commits = measurement.committed_commands,
        batch = measurement.documents_per_commit(),
        frame = measurement.frame_bytes_per_document(),
        segment = measurement.segment_bytes_per_document(),
        busy = measurement.writer_busy_us_per_document(),
        rotations = measurement
            .rotations
            .map_or_else(|| "none".to_owned(), |rotations| rotations.to_string()),
        waits = measurement
            .rotation_waits
            .map_or_else(|| "none".to_owned(), |waits| waits.to_string()),
        checkpoint_waits = measurement
            .checkpoint_rotation_waits
            .map_or_else(|| "none".to_owned(), |waits| waits.to_string()),
        emitted = measurement
            .emitted
            .map_or_else(|| "none".to_owned(), |emitted| emitted.to_string()),
        drains = measurement
            .outbox_drains
            .map_or_else(|| "none".to_owned(), |drains| drains.to_string()),
        deploy = measurement.first_deploy.as_secs_f64() * 1000.0,
        lifecycle = measurement.lifecycle.as_secs_f64() * 1000.0,
        in_place = measurement
            .in_place_on_demand
            .map_or_else(|| "none".to_owned(), |count| count.to_string()),
        p50 = measurement.write_p50.as_secs_f64() * 1000.0,
        p99 = measurement.write_p99.as_secs_f64() * 1000.0,
        max = measurement.write_max.as_secs_f64() * 1000.0,
        outbox = measurement
            .outbox
            .as_ref()
            .map_or_else(String::new, |outbox| {
                format!(
                    " outbox_events={events} outbox_delivered_in_window={delivered} \
                 outbox_lag_max_ms={max:.0} outbox_lag_p99_ms={p99:.0} \
                 outbox_lags_over_1s={over} outbox_idle_after_ms={idle:.0}",
                    events = outbox.events,
                    delivered = outbox.delivered_in_window,
                    max = outbox.max_lag.as_secs_f64() * 1000.0,
                    p99 = outbox.p99_lag.as_secs_f64() * 1000.0,
                    over = outbox.lags_over_one_second,
                    idle = outbox.idle_after.as_secs_f64() * 1000.0,
                )
            }),
        commit = measurement.commit_us_per_document(),
        apply = measurement.final_apply_us_per_document(),
    );
}

/// Every mechanism against the baseline. The byte deltas are the attribution;
/// the throughput delta is reported beside them and is only meaningful when it
/// clears this host's run-to-run spread.
fn report_deltas(measurements: &[VariantMeasurement]) {
    let Some(base) = measurements.iter().find(|row| row.name == "base") else {
        return;
    };
    println!();
    for row in measurements.iter().filter(|row| row.name != "base") {
        let frame = row.frame_bytes_per_document() - base.frame_bytes_per_document();
        let segment = row.segment_bytes_per_document() - base.segment_bytes_per_document();
        let rate = if base.documents_per_second() > 0.0 {
            (row.documents_per_second() / base.documents_per_second() - 1.0) * 100.0
        } else {
            0.0
        };
        println!(
            "perf-surface delta {name} vs base: \
             frame_bytes_per_doc={frame:+.1} \
             segment_bytes_per_doc={segment:+.1} \
             writer_busy_us_per_doc={busy:+.1} \
             final_apply_us_per_doc={apply:+.1} \
             throughput={rate:+.1}%",
            name = row.name,
            busy = row.writer_busy_us_per_document() - base.writer_busy_us_per_document(),
            apply = row.final_apply_us_per_document() - base.final_apply_us_per_document(),
        );
    }
}
