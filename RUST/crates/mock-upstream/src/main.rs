use clap::Parser;
use mock_upstream::{spawn_mock_upstream, MockConfig};

#[derive(Debug, Parser)]
#[command(name = "mock-upstream", about = "Deterministic OpenAI-compatible mock upstream server")]
struct Cli {
    #[arg(long, default_value_t = 9999)]
    port: u16,

    #[arg(long, default_value_t = 0.0)]
    fault_rate: f64,

    #[arg(long, default_value_t = 40)]
    prefill_ms: u64,

    #[arg(long, default_value_t = 12)]
    chunk_ms: u64,

    #[arg(long, default_value_t = 8)]
    chunks: usize,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    let cfg = MockConfig {
        port: cli.port,
        base_prefill_ms: cli.prefill_ms,
        jitter_ms: 40,
        chunk_interval_ms: cli.chunk_ms,
        chunks_per_stream: cli.chunks,
        fault_rate: cli.fault_rate,
    };

    let handle = spawn_mock_upstream(cfg).await?;
    eprintln!(
        "[mock-upstream] Listening on {} (base_url={}, status_url={})",
        handle.addr,
        handle.base_url(),
        handle.status_url()
    );

    tokio::signal::ctrl_c().await?;
    eprintln!("[mock-upstream] Shutting down...");
    handle.shutdown();
    Ok(())
}
