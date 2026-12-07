#[tokio::main]
async fn main() -> anyhow::Result<()> {
    oab_cli::run_cli().await
}
