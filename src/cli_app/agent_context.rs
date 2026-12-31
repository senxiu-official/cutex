use anyhow::anyhow;

use super::agent_bus_config;
use super::agent_bus_runtime;

use cutex::agent_bus::client::agent_bus_fetch_agents;
use cutex::agent_bus::model::AgentBusAgent;
use cutex::config::env::CUTEX_AGENT_ID_ENV_VAR;
use cutex::profiles::model::CodezConfig;

pub(crate) fn current_live_agent() -> anyhow::Result<AgentBusAgent> {
    let (_, agent, _) = current_live_agent_context()?;
    Ok(agent)
}

pub(crate) fn current_live_agent_context(
) -> anyhow::Result<(CodezConfig, AgentBusAgent, Vec<AgentBusAgent>)> {
    let config = agent_bus_config::ensure_agent_bus_config(true, None)?;
    agent_bus_runtime::ensure_agent_bus_running(&config, true)?;
    let current_agent_id = cutex::config::env::var(CUTEX_AGENT_ID_ENV_VAR)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());
    let agents = agent_bus_fetch_agents(&config)?;
    let agent = match current_agent_id.as_deref() {
        Some(id) if !id.starts_with("claude.") => agents
            .iter()
            .find(|agent| agent.id == id)
            .cloned()
            .ok_or_else(|| anyhow!("Current TethysUNE Core agent is not registered on the bus: {id}"))?,
        claimed => claude_shell_agent(&agents, claimed)?.ok_or_else(|| {
            anyhow!(
                "No current TethysUNE Core agent is visible. Start cute-codex through `tethys-une-core --agent` or `tethys-une-core run <profile> --agent`."
            )
        })?,
    };
    Ok((config, agent, agents))
}

fn claude_shell_agent(
    agents: &[AgentBusAgent],
    claimed: Option<&str>,
) -> anyhow::Result<Option<AgentBusAgent>> {
    let candidates = agents
        .iter()
        .filter(|agent| agent.id.starts_with("claude.") && claimed.is_none_or(|id| agent.id == id));
    let mut candidates = candidates.peekable();
    if candidates.peek().is_none() {
        return Ok(None);
    }
    let Ok(ancestors) = cutex::runtime::claude::shell_ancestors() else {
        return Ok(None);
    };
    let mut matches = candidates.filter(|agent| {
        ancestors.iter().any(|(pid, birth)| {
            *pid == agent.pid && cutex::runtime::claude::matches_shell_agent(agent, *birth)
        })
    });
    let result = matches.next().cloned();
    anyhow::ensure!(
        matches.next().is_none(),
        "Current Claude shell identity is ambiguous"
    );
    Ok(result)
}

pub(crate) fn normalize_session_id(session_id: &str) -> anyhow::Result<String> {
    let session_id = session_id.trim();
    if session_id.is_empty() {
        anyhow::bail!("Session id cannot be empty");
    }
    Ok(session_id.to_string())
}
