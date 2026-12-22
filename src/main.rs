mod broker;
mod cli;
mod log;
mod metrics;
mod server;

use std::collections::HashMap;
use std::process::ExitCode;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use clap::Parser;
use tiny_http::Server;

use broker::{Broker, Result, now};
use cli::{Cli, check_labels, check_prefix, or_env};
use metrics::{Config, Metrics};
use server::App;

fn run(cli: Cli) -> Result<()> {
    log::set_level(cli.log_level);
    let transport: HashMap<_, _> =
        or_env(cli.broker_transport_option, "CE_BROKER_TRANSPORT_OPTION")?
            .into_iter()
            .collect();
    let ssl: HashMap<_, _> = or_env(cli.broker_ssl_option, "CE_BROKER_SSL_OPTION")?
        .into_iter()
        .collect();
    let static_labels = or_env(cli.static_label, "CE_STATIC_LABEL")?;
    check_labels(&static_labels)?;
    check_prefix(&cli.metric_prefix)?;
    if let Some(accept) = &cli.accept_content
        && accept.split(',').any(|c| !c.trim().ends_with("json"))
    {
        warn!("Only JSON events are supported, ignoring the rest of --accept-content {accept}");
    }

    let metrics = Metrics::new(Config {
        prefix: cli.metric_prefix,
        static_labels,
        buckets: cli.buckets.0,
        queue_wait_buckets: cli.queue_wait_buckets.0,
        worker_timeout: cli.worker_timeout.into(),
        purge_after: cli.purge_offline_worker_metrics.into(),
        generic_sent: cli.generic_hostname_task_sent_metric,
        generic_worker: cli.generic_hostname_worker_task_metric,
        default_queue: cli.default_queue_name,
        max_tasks: cli.max_tasks,
    });
    let broker = Broker::new(&cli.broker_url, &transport, &ssl)?;
    let app = Arc::new(App::new(broker, metrics, cli.queues));

    // As PID 1 in a container, SIGTERM is ignored unless there is a handler.
    ctrlc::set_handler(|| std::process::exit(0))?;

    let server = Server::http((cli.host.as_str(), cli.port))
        .map_err(|e| format!("can't listen on {}:{}: {e}", cli.host, cli.port))?;
    info!(
        "celery-stalk {} listening on http://{}",
        env!("CARGO_PKG_VERSION"),
        server.server_addr()
    );
    app.serve(server);

    loop {
        let Err(e) = app.broker.consume(|events| {
            let now = now();
            let mut metrics = lock(&app.metrics);
            for event in events {
                metrics.event(event, now);
            }
        }) else {
            continue;
        };
        if cli.retry_interval == 0 {
            return Err(e);
        }
        error!("Lost the broker, retrying in {}s: {e}", cli.retry_interval);
        std::thread::sleep(Duration::from_secs(cli.retry_interval));
    }
}

fn main() -> ExitCode {
    match run(Cli::parse()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            error!("{e}");
            ExitCode::FAILURE
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // Panics abort the process, so a poisoned lock can't be observed.
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}
