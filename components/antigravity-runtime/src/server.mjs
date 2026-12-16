import { existsSync } from 'node:fs';

// The release bundles the shared app-server source beside this entry point.
// An unbundled source checkout uses the same copies from the Kimi component.
const packaged = new URL('./shared/server.mjs', import.meta.url);
const { configFromEnv, startServer } = await import(existsSync(packaged) ? packaged : new URL('../../kimi-runtime/src/server.mjs', import.meta.url));

try {
  const config = configFromEnv();
  if (!config.readOnly && process.argv[2] !== '--cutex-daemon-pipe') {
    console.error('acp_daemon_transport_required: Antigravity needs a Cutex daemon with private ACP transport.');
    process.exit(78);
  }
  if (config.redaction || config.secretEnvMappings?.length || config.kimiHome) {
    throw new Error('Antigravity accepts no provider credential files or mappings');
  }
  const env = { ...config.env, AGY_CLI_DISABLE_AUTO_UPDATE: 'true' };
  delete env.CUTEX_ACP_NODE_ROOT;
  for (const key of Object.keys(env)) {
    if (/^(GEMINI_API_KEY|GOOGLE_API_KEY|GOOGLE_APPLICATION_CREDENTIALS|GOOGLE_GENAI_USE_VERTEXAI|AGY_ADC_AUTH|GOOGLE_CLOUD_PROJECT|GOOGLE_CLOUD_LOCATION)$/i.test(key)) {
      delete env[key];
    }
  }
  const server = await startServer({ ...config, env, provider: 'antigravity' });
  const stop = () => { void server.close().catch(() => { process.exitCode = 1; }); };
  process.once('SIGINT', stop);
  process.once('SIGTERM', stop);
} catch (error) {
  const code = error?.approvalCode === 'acp_approval_mode_unknown' ? 'acp_approval_mode_unknown'
    : error?.code === -32000 ? 'antigravity_signed_out' : 'antigravity_start_failed';
  // Do not print untrusted provider diagnostics or credentials.
  console.error(code);
  process.exitCode = 1;
}
