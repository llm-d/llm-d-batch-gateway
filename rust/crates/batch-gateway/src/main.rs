//! `batch-gateway`: the OpenAI-compatible Files and Batch API gateway.

use std::{path::PathBuf, process::ExitCode};

use anyhow::Context as _;
use batch_gateway::{
    app,
    config::Config,
    migrate::{self, Mode, Outcome},
    shutdown,
    telemetry::{self, Telemetry},
    transfer::{self, Destination},
};
use clap::{CommandFactory as _, Parser, Subcommand, error::ErrorKind};

/// Exit code of `migrate --dry-run`, `--verify` and `--status` when
/// migrations are pending.
const EXIT_PENDING: u8 = 3;

/// Command line arguments.
#[derive(Debug, Parser)]
#[command(version, about)]
struct Args {
    /// Path of the YAML configuration file.
    #[arg(long, env = "BATCH_GATEWAY_CONFIG")]
    config: PathBuf,
    /// Validate the configuration and exit without starting any role or
    /// connecting to anything.
    #[arg(long)]
    check: bool,
    /// Run a command instead of the configured roles.
    #[command(subcommand)]
    command: Option<Command>,
}

/// Commands besides serving.
#[derive(Debug, Subcommand)]
enum Command {
    /// Transfer drained state between Go and Rust; validates without writing unless --apply.
    Transfer {
        /// Destination implementation.
        #[arg(long, value_enum)]
        to: Destination,
        /// Commit after validation. Stop every API, worker and GC first.
        #[arg(long)]
        apply: bool,
        /// Acknowledge that Go will run without batch token-budget enforcement.
        #[arg(long)]
        disable_batch_quota: bool,
        /// Charge per Go-period batch with missing usage when restoring Rust quotas.
        #[arg(long)]
        unknown_usage_tokens: Option<u64>,
    },
    /// Apply pending schema migrations to the configured tables and exit.
    /// Exits 0 when the schema is current, 1 on error, and 3 when
    /// `--dry-run`, `--verify` or `--status` find migrations pending.
    Migrate {
        /// Print the pending migrations without applying them.
        #[arg(long, conflicts_with_all = ["verify", "status"])]
        dry_run: bool,
        /// Check the history and every table against its contract without
        /// changing anything.
        #[arg(long, conflicts_with = "status")]
        verify: bool,
        /// Print the applied and pending migrations.
        #[arg(long)]
        status: bool,
    },
}

fn main() -> anyhow::Result<ExitCode> {
    let args = Args::parse();
    if args.check && args.command.is_some() {
        Args::command()
            .error(
                ErrorKind::ArgumentConflict,
                "--check cannot be used with a command",
            )
            .exit();
    }
    let config = Config::load(&args.config, |name| std::env::var(name).ok())
        .with_context(|| format!("load {}", args.config.display()))?;
    let rust_log = std::env::var("RUST_LOG").ok();
    if args.check {
        telemetry::init_stderr(&config.logging, rust_log.as_deref()).context("set up logging")?;
        config
            .validate()
            .with_context(|| format!("validate {}", args.config.display()))?
            .log_compat();
        app::preflight(&config).context("check the configuration")?;
        return Ok(ExitCode::SUCCESS);
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("start the Tokio runtime")?;
    if let Some(Command::Transfer {
        to,
        apply,
        disable_batch_quota,
        unknown_usage_tokens,
    }) = &args.command
    {
        let options = transfer::Options {
            to: *to,
            apply: *apply,
            disable_batch_quota: *disable_batch_quota,
            unknown_usage_tokens: *unknown_usage_tokens,
        };
        let report = runtime
            .block_on(transfer::run(&config, &options))
            .context("transfer state")?;
        serde_json::to_writer_pretty(std::io::stdout().lock(), &report)?;
        return Ok(ExitCode::SUCCESS);
    }
    if let Some(Command::Migrate {
        dry_run,
        verify,
        status,
    }) = args.command
    {
        telemetry::init_stderr(&config.logging, rust_log.as_deref()).context("set up logging")?;
        let mode = if dry_run {
            Mode::DryRun
        } else if verify {
            Mode::Verify
        } else if status {
            Mode::Status
        } else {
            Mode::Apply
        };
        let outcome = runtime
            .block_on(migrate::run(&config, mode, &mut std::io::stdout().lock()))
            .context("migrate")?;
        return Ok(match outcome {
            Outcome::Current => ExitCode::SUCCESS,
            Outcome::Pending => ExitCode::from(EXIT_PENDING),
        });
    }
    runtime.block_on(async move {
        let telemetry = Telemetry::init(&config.logging, &config.tracing, rust_log.as_deref())
            .context("set up logging")?;
        let result = run(&args, &config).await;
        telemetry.shutdown();
        result.map(|()| ExitCode::SUCCESS)
    })
}

/// Validate the configuration, start every role and run until SIGTERM or
/// SIGINT.
async fn run(args: &Args, config: &Config) -> anyhow::Result<()> {
    let validated = config
        .validate()
        .with_context(|| format!("validate {}", args.config.display()))?;
    validated.log_compat();
    let running = app::start(config, validated)
        .await
        .context("start batch-gateway")?;
    running
        .run_until(shutdown::os_signal())
        .await
        .context("run batch-gateway")
}
