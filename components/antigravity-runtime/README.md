# antigravity-runtime · Windows and Linux x64

This source-only component runs the owner-installed official Google Antigravity CLI 1.5.20. The component contains only cutex adapter code. Install dependencies for the same OS user that runs cutex. Use a separate versioned path for the official Google executable. Follow [Google's terminal authentication instructions](https://antigravity.google/docs/acp/) with `agy acp --login` and complete verification if prompted.

For a managed cutex test installation, set the following in the environment of the component installer. Use absolute, owner-controlled paths.

| Variable | Requirement |
| --- | --- |
| `CUTEX_ANTIGRAVITY_CLI` | Official 1.5.20 executable for the host's x64 platform. Cutex checks a separate SHA-256 pin for each platform. |
| `CUTEX_ANTIGRAVITY_NODE` | Node 24.9.0 or later in the Node 24 series. |
| `CUTEX_ANTIGRAVITY_NODE_ROOT` | A private npm prefix containing `node_modules/ws` 8.22.0. |

Run `cutex component install antigravity-runtime --from-source <absolute cutex checkout>`. Source installation copies and receipts the shared ACP implementation. The installed component and launch bindings contain no Google credentials. Antigravity runs with automatic updates disabled. Components and sessions pin their original paths.

On Linux, extract `antigravity` from the [Google 1.5.20 Linux x64 archive](https://storage.googleapis.com/antigravity-public/antigravity-cli/1.5.20-6722198040346624/linux-x64/manifest.json) after checking the archive against the manifest's SHA-512. The Cutex process and the login terminal need the same running, unlocked Secret Service. An explicit `DBUS_SESSION_BUS_ADDRESS` is inherited. A service without that variable uses its own UID's standard `/run/user/<uid>/bus` socket when present. Cutex uses a private data directory for each agent.

Antigravity uses its native Default mode. Cutex applies the session approval policy to permission requests from ACP. Antigravity does not provide a Cutex workspace sandbox.
