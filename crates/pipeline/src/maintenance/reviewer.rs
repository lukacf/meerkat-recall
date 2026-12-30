//! Recall-owned agent runtime for bounded reviews of prepared knowledge-base evidence.
use std::sync::Arc;

use elephant_storage::{SpaceConfigRepository, StorageClient};
use elephant_types::provider_binding::{ModelBindingProvenance, ModelOperation};
use meerkat::{AgentBuildConfig, AgentFactory, RunResult, ToolCategoryOverride};
use meerkat_core::{types::ContentInput, Config};

use crate::{PipelineError, PipelineResult};

/// A review task supplies its schema, instructions and already selected evidence.
/// Recall controls transport, agent capabilities and the final write independently.
pub(super) async fn run(
    storage: &StorageClient,
    space: &str,
    operation: ModelOperation,
    mut build: AgentBuildConfig,
    prompt: String,
) -> PipelineResult<(RunResult, ModelBindingProvenance)> {
    build.override_builtins = ToolCategoryOverride::Disable;
    build.override_memory = ToolCategoryOverride::Disable;
    build.override_comms = ToolCategoryOverride::Disable;
    build.override_schedule = ToolCategoryOverride::Disable;
    build.override_workgraph = ToolCategoryOverride::Disable;
    build.override_image_generation = ToolCategoryOverride::Disable;
    build.override_shell = ToolCategoryOverride::Disable;
    build.override_mob = ToolCategoryOverride::Disable;
    let binding = crate::provider_dispatch::govern_agent_build(
        SpaceConfigRepository::new(storage.clone()),
        space,
        operation,
        &mut build,
    )
    .await?;
    // Future feature unification must not move private review transcripts to a file-backed store.
    build.session_store_override = None;
    let factory = AgentFactory::new("/tmp/elephant-maintenance")
        .session_store(Arc::new(meerkat::MemoryStore::new()));
    let mut agent = Box::pin(factory.build_agent(build, &Config::default()))
        .await
        .map_err(|e| {
            PipelineError::ExtractionError(format!("Maintenance review agent build failed: {e}"))
        })?;
    let result = Box::pin(agent.run(ContentInput::Text(prompt)))
        .await
        .map_err(|e| {
            PipelineError::ExtractionError(format!("Maintenance review agent failed: {e}"))
        })?;
    if result.terminal_cause_kind.is_some() {
        return Err(PipelineError::ExtractionError(
            "Maintenance review agent did not complete".into(),
        ));
    }
    Ok((result, binding))
}
