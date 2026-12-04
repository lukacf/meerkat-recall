//! Explicit private output and finite budgets; preparation precedes target connection.
use anyhow::{ensure, Context};
use clap::Args;
use std::path::PathBuf;
use std::time::{Duration, Instant};
#[derive(Args, Debug, Clone, Default)]
#[expect(
    clippy::struct_field_names,
    reason = "Preserve the existing clap option names and cross-field requirements."
)]
pub struct NativeBaselineProofArgs {
    /// New private JSONL complete native payload companion; never a public response.
    #[arg(long, requires_all = ["native_baseline_proof_limits", "native_baseline_proof_seconds"])]
    pub native_baseline_proof: Option<PathBuf>,
    /// Exact finite storage Limits JSON (`rows/tables/nodes/bytes/page_rows`).
    #[arg(long, requires = "native_baseline_proof")]
    pub native_baseline_proof_limits: Option<PathBuf>,
    /// One original deadline, starting before preflight/target connection. The
    /// outer operation deadline still applies and is never extended by capture.
    #[arg(long, requires = "native_baseline_proof")]
    pub native_baseline_proof_seconds: Option<u64>,
}
impl NativeBaselineProofArgs {
    pub fn prepare(
        &self,
    ) -> anyhow::Result<Option<elephant_storage::baseline_physical_proof::Request>> {
        let Some(path) = &self.native_baseline_proof else {
            return Ok(None);
        };
        let seconds = self
            .native_baseline_proof_seconds
            .context("finite proof deadline required")?;
        ensure!(seconds > 0, "proof deadline must be positive");
        let deadline = Instant::now()
            .checked_add(Duration::from_secs(seconds))
            .context("proof deadline overflow")?;
        let limits_path = self
            .native_baseline_proof_limits
            .as_ref()
            .context("proof limits required")?;
        let limits = elephant_storage::baseline_physical_proof::read_limits(limits_path)?;
        Ok(Some(
            elephant_storage::baseline_physical_proof::Request::prepare(path, limits, deadline)?,
        ))
    }
}
