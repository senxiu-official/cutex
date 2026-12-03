# antigravity-runtime · Windows x64

This source-only component runs the owner-installed official Google Antigravity CLI 1.5.20. The component contains only cutex adapter code. Install dependencies for the same Windows user that runs cutex. Use a separate versioned path for the official Google executable. The CLI uses the Windows user's Google login. Follow Google's terminal authentication instructions with `agy acp --login` and complete verification if prompted.

For a managed cutex test installation, set the following in the environment of the component installer. Use absolute, owner-controlled paths.

| Variable | Requirement |
| --- | --- |
| `CUTEX_ANTIGRAVITY_CLI` | Official Windows x64 1.5.20 executable. The expected SHA-256 is fixed in cutex. |
| `CUTEX_ANTIGRAVITY_NODE` | Node 24.9.0 or later in the Node 24 series. |
| `CUTEX_ANTIGRAVITY_NODE_ROOT` | A private npm prefix containing `node_modules/ws` 8.22.0. |

Run `cutex component install antigravity-runtime --from-source <absolute cutex checkout>`. Source installation copies and receipts the shared ACP implementation. The installed component and launch bindings contain no Google credentials. Antigravity runs with automatic updates disabled. Components and sessions pin their original paths. The first phase supports Windows x64.
