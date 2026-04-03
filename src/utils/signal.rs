use anyhow::{Context, Result};
use tokio::sync::broadcast;
use tracing::info;

#[cfg(unix)]
pub async fn wait_for_shutdown(shutdown_tx: broadcast::Sender<()>) -> Result<()> {
    use tokio::signal::unix::{signal, SignalKind};

    let mut sigterm =
        signal(SignalKind::terminate()).context("Failed to register SIGTERM handler")?;
    let mut sigint =
        signal(SignalKind::interrupt()).context("Failed to register SIGINT handler")?;
    let mut sigquit = signal(SignalKind::quit()).context("Failed to register SIGQUIT handler")?;

    let received = tokio::select! {
        _ = sigterm.recv() => "SIGTERM",
        _ = sigint.recv() => "SIGINT",
        _ = sigquit.recv() => "SIGQUIT",
    };

    info!("Received shutdown signal: {}", received);
    let _ = shutdown_tx.send(());
    Ok(())
}

#[cfg(not(unix))]
pub async fn wait_for_shutdown(shutdown_tx: broadcast::Sender<()>) -> Result<()> {
    tokio::signal::ctrl_c()
        .await
        .context("Failed to listen for Ctrl-C")?;

    info!("Received shutdown signal: Ctrl-C");
    let _ = shutdown_tx.send(());
    Ok(())
}
