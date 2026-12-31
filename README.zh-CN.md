<p align="center"><img src="./docs/assets/tethys-une-wordmark.png" width="360" alt="TethysUNE"></p>

<h1 align="center">TethysUNE Core</h1>

<p align="center"><a href="README.md">English</a> · <b>简体中文</b></p>

[下载](https://github.com/senxiu-official/tethys-une-core/releases) · [更新记录](CHANGELOG.md) · [可选组件](components/README.md) · [已知问题](docs/KNOWN-ISSUES.md)

> **Linux 沙盒：** Native 0.177.3-r86 不自带 bubblewrap。Linux 上的 Codex 智能体需要系统里的 `bwrap`，
> 以及允许它创建用户命名空间的主机策略；见[已知问题](docs/KNOWN-ISSUES.md)（英文）。
>
> 除 Codex 以外的智能体程序都是可选组件：`claude-runtime`（Claude Code）、`kimi-runtime`（Kimi Code）、
> `dsh-runtime`（DeepSeek Harness）和 `antigravity-runtime`（Google Antigravity）。长时间作业（Linux）需要 `job-service` 组件。
> 在托管安装上运行 `tethys-une-core component install <名字>` 安装，或在桌面端安装：「设置 › 智能体程序」，或在需要组件的功能处点「安装」按钮
> （[components/README.md](components/README.md)）。

TethysUNE Core 是 TethysUNE 的后端，负责在你自己的电脑上运行编程智能体。每个智能体运行在一个智能体程序上：Codex
（[cute-codex](https://github.com/senxiu-official/cute-codex)，OpenAI Codex 的分支）、Claude Code（通过
[`components/claude-runtime/`](components/claude-runtime/) 里的适配器），或者通过各自适配器组件运行的 Kimi Code、
DeepSeek Harness、Google Antigravity。后台服务保存所有状态：智能体、项目、队列、委托、账号和用量。

客户端通过 Management v2 HTTP / SSE 接口和它通信。主要的客户端是
[桌面端](https://github.com/senxiu-official/tethys-une)，另外还有命令行（`tethys-une-core …`）和会话 TUI
（不带参数运行 `tethys-une-core`）。

后端支持 Linux x64 和 Windows x64 主机。在 macOS 上，TethysUNE 桌面端连接运行在 Windows 或 Linux 上的 TethysUNE Core 主机。
可选的 Job Service（长时间作业和 NCI 远程作业）只能装在 Linux 主机上。

本文对应 0.3.1「Everflow」发布组合（TethysUNE 桌面端 0.3.1，TethysUNE Core 0.3.1）。桌面端和 TethysUNE Core 的 0.3.0 都已准备但从未发布，由 0.3.1 取代。

## 0.3.1 的命令

安装后使用 `tethys-une-core`。旧脚本里的 `cutex` 继续可用，不会提示弃用。
两者指向同一套安装，参数、工作目录、退出码和中断行为都保持一致。
短命令可选，以安装时的提示为准，遇到同名程序就跳过。若完整命令被占用，安装程序会报告冲突，
请先解决冲突再使用该命令。安装程序不会覆盖其他程序或抢占 PATH 顺序。

```sh
tethys-une-core instance show --json
```

这条命令应与 `cutex instance show --json` 选中同一个实例。升级时保留原服务组和数据目录。若路径不一致，请参阅[独立实例](docs/INSTANCES.md)。

客户端继续通过 `POST /v2/sessions/{cutexSessionId}/cutex/requests` 调用原有的 71 个 `cutex/` 方法。
事件、`cutex.<uuid>` 会话 ID、`cutex:` 链接和 MCP 键 `cutex`、`cutex_job` 均保持不变。
历史版本见 [CHANGELOG.md](CHANGELOG.md)。

## 功能

**智能体协作**
- 智能体总线：智能体可以列出彼此、互相发消息（`agent_list`、`agent_tell`）。每个智能体用自己的凭据认证。
- 委托：一个智能体把任务交给另一个智能体（`agent_delegate`），可以等结果，也可以先做别的；能查看进度，
  也能回答对方的提问（`question_answer`）。所有委托你都能看到，也可以停止。单个智能体可以暂停。
- 过长的消息和结果存成文档，接收方需要时再读。已结束的委托和消息进入可搜索的归档。
- 项目把智能体按工作目录分组。项目可以有一个主管（Director）；主管和它授权的副主管可以创建、启动、
  停止和替换成员。不同项目的智能体互相看不到，除非你把项目连起来，或者给某个项目单独授权某个智能体。
- 项目记忆会在启动时加进每个成员的指令里。项目议程：你、主管和副主管可以把委托挂到项目的议程上（`agenda`）。
- 个人助理：你设置的智能体，替你在选定的项目之间安排工作，项目可以在这台主机上，也可以在已配对的主机上。助理为各项目的主管
  起草请求，默认要你确认后才发出；它还会记提醒，也可以写简报。
- 闹钟：智能体可以给自己或别的智能体定一条稍后送达的消息。你可以查看和取消。
- 通知：智能体可以给你发消息（`owner_notify`），也可以要求你回复。通知级别决定哪些事件、以什么方式通知你；
  通知 worker 把通知转发到 webhook（用 `tethys-une-core service install` 安装时它运行在管理服务里；其他情况把 `tethys-une-core notify run` 作为单独的服务运行）。
- 审批：超出智能体自身权限的操作（比如使用标记为“需要审批”的账号）要等你批准或拒绝。
- 工作流：一个经过批准的脚本启动一次性的步骤智能体，并汇总它们的结果。
- 笔记和侧聊：只属于你自己的笔记（智能体看不到），以及在 Codex 智能体或运行时支持侧聊的 Claude 智能体旁边开的临时侧聊。
- 跨主机 peers：两台主机配对后，智能体可以委托或发消息给 `名字@主机`。配对之前不开启。
- 用户和设备：接口默认只监听本机回环地址，也可以开启 tailnet 地址。设备用一次性配对码配对，各自有自己的令牌。
  可以给其他用户开放指定的项目和智能体，他们各自管理自己的设备。

**智能体可用的工具**
- `cutex` MCP 服务给每个智能体提供上面的总线、委托、闹钟和项目工具，按角色筛选。面向智能体的工具和字段都用 `account`
  （例如 `account_list`）。
- 服务：智能体登记自己运行的 Web 服务（`service_register`、`service_list` 等），你通过带认证的代理打开。
- 成果：智能体发布结果，给你和其他智能体看（`artifact_publish`、`artifact_list`、`artifact_read`）。
- 浏览器：智能体使用你在桌面端借给它的内置浏览器标签页（`browser_*`）。
- 网页搜索：通过智能体自己的服务商搜索（`web_search`），是 Codex API key 类账号的开关，默认关闭。

**账号和用量**
- 账号（原名 Profile）支持 ChatGPT 登录、Claude 订阅或 API key、Kimi 订阅、Google Antigravity 登录和 OpenAI 兼容的 API key，
  带服务商预设（例如 DeepSeek、Kimi、智谱 GLM、MiniMax）和模型列表。同一个模型可以有多个命名配置。账号可以从 CC Switch 导入。
- 每个智能体用一个账号，可以换成同一服务商系列的另一个账号。
- 服务商提供额度和套餐信息时直接显示。Claude 因用量上限中断的一轮，可以在额度重置后自动继续。
- 按智能体、账号、模型和日期统计 token 用量，按价格表估算费用，可用美元、澳元或人民币显示。
  在 TethysUNE Core 之外运行的 Claude Code、Codex 和 ZCode 的用量也可以导入。用量记录只存数量和 ID，不存提示词和回复。

**会话**
- 一个智能体就是一个持久会话、一个原生线程。关掉客户端或重启后台服务后会话仍在；机器重启后，
  后台服务会提示把之前在线的运行时恢复。
- 每一轮都可以排队、引导或停止。给离线智能体发的输入可以直接把它启动。
- 分叉智能体、回退到之前的某一轮，或者只撤销某一轮改动的文件。也可以归档或删除。
- 文件、git 状态和改动对比、终端、图片附件都经过接口，另一台机器上的客户端用法一样。

**主机**
- 能力发现（`GET /v2/capabilities`）和接口的 JSON Schema（`tethys-une-core management schema export --out <目录>`）。
- 主机健康检查（`GET /v2/health`）。
- `tethys-une-core service install` 把后台服务安装为用户服务（Linux 上是 systemd 用户单元，Windows 上是登录任务）：智能体总线和管理服务，管理服务同时运行通知 worker（webhook、通知状态）。
- 托管安装的签名后端更新：在桌面端「设置 › 更新 › 主机后端更新」里，或用 `tethys-une-core upgrade …`。先下载并校验，等所有智能体空闲后再更新，
  可以回滚，也有更新历史。「维护升级」卡片只在已准备好经过验证的版本计划的主机上出现；本次发布不包含准备计划的工具。
- 可选组件，按需安装、更新和移除（`tethys-une-core component`、`/v2/components`）：智能体程序 `claude-runtime`、`kimi-runtime`、
  `dsh-runtime` 和 `antigravity-runtime`（Linux 和 Windows），以及 `job-service`（智能体的长时间作业，Linux）。
  桌面端的「设置 › 智能体程序」从签名的组件列表安装和移除智能体程序。见 [components/README.md](components/README.md)。
- `tethys-une-core uninstall --dry-run` 预览移除托管安装；`--apply` 执行移除（加 `--remove-data` 会同时删除数据）。
- 用不同的数据目录运行相互独立的实例（`TETHYS_UNE_HOME`）。

## 安装

可以用发布的二进制安装，也可以从源码构建。完整的安装指南两种方式都涵盖，包括 TethysUNE Core、
cute-codex、可选组件和桌面端，人照着做或者交给编程助手执行都可以：

**[AGENT-INSTALL.md](https://github.com/senxiu-official/tethys-une/blob/release/docs/install/AGENT-INSTALL.md)**
（在 tethys-une 仓库里，英文）

**签名引导安装器（全新安装）。** `cutex-0.3.1` 发布附带 `cutex-bootstrap-windows-x64.exe` 和
`cutex-bootstrap-linux-x64`（各带 `.minisig`）时可以使用，适用于 Windows，以及使用 systemd 用户服务的 Linux。在还没有后端数据的主机上，
它会装上托管的 TethysUNE Core 并启动服务；它不安装桌面端，也不安装 Codex 运行时。主机上已有后端数据、又不是托管安装时，它会拒绝安装，
所以手动部署的主机继续用原有方式升级。在使用 `release` 通道的旧版托管安装上，它会改为把后端完整升级到自己的版本（新会话默认使用新的 Codex 运行时，已安装的组件随之更新），只是不把已有智能体换到新运行时；但只在这次升级可以回退时才做：遇到单向升级，它在改动任何东西之前就拒绝，而从 0.2.x 升到 0.3.1 都是单向的。这类主机请在桌面端的「设置 › 更新 › 主机后端更新」中输入版本名确认升级，或在主机上运行 `cutex upgrade apply --confirm-one-way 0.3.1`。运行前先验证 `.minisig`（见下），并在主机本机、用将要拥有这套安装的账户运行
（安装指南 B.2a 节）。

**发布的二进制。** 每个[后端发布版本](https://github.com/senxiu-official/tethys-une-core/releases)都附有
GitHub Actions 从对应标签的提交构建的 `cutex` + `cutex-mcp`（Linux x64 和 Windows x64，Windows 上两者均带 `.exe` 后缀），以及签名的 `manifest.json`，
其中列出每个压缩包的大小和 SHA-256。每个文件都用 minisign 签名（`<文件>.minisig`），用发布公钥校验；后端更新信任的也是这把公钥
（`src/upgrade/keys.rs`，其中还有一把用于轮换的离线备用公钥）：

```sh
minisign -Vm <文件> -P RWRH9INhAb2gACJAg/h5EBjbudos2LXj6K+5hRBEGeVLDKaKzE+FICmS
```

Linux 和 Windows 可按指南 B 节设置托管安装，之后通过 `tethys-une-core upgrade` 或桌面端的「设置 › 更新 › 主机后端更新」更新。本发布组合：TethysUNE Core
0.3.1，配套 cute-codex Native 0.177.3-r86；可选组件 Claude 运行时 claude-r83 和
Job Service 0.1.5。Windows 和 macOS 的桌面应用没有用付费证书做代码签名，第一次启动时 Windows SmartScreen 和 macOS Gatekeeper
会提示（指南写了该点哪里）；这里的命令行程序不受影响。

**从源码**单独构建 TethysUNE Core。它没有自己的工具链文件，用 cute-codex 的 `codex-rs/rust-toolchain.toml` 指定的 Rust
工具链（安装指南第 4 节）：

```sh
git clone --branch v0.3.1 https://github.com/senxiu-official/tethys-une-core.git cutex
cd cutex
cargo +<工具链> build --locked --release --bin cutex --bin cutex-mcp
./target/release/cutex --version
```

0.3.1 保留原有 Cargo 构建目标和程序文件名。安装命令入口前，直接运行构建出的文件。请配套使用同一版本的两个文件。
`cutex` 是后台服务、命令行和 TUI，`cutex-mcp` 是智能体使用的 MCP 服务。之后的步骤（数据目录、
`tethys-une-core service install`，以及智能体运行所需的 cute-codex 或其他智能体程序）见安装指南。

**可选组件。** 在托管安装上，运行 `tethys-une-core component install claude-runtime`
即可安装 Claude 运行时。在 Linux 上需要长时间作业时，运行 `tethys-une-core component install job-service`。
也可以在桌面端点击「安装」。

**桌面下载。** TethysUNE 0.3.1 的桌面包仍叫 `cutex-desktop-0.3.1-*`。
桌面程序也可能叫 `cutex` 或 `cutex.exe`（macOS 上为 `Cutex.app`）。运行命令前请核对安装路径。

## 运行模型

| 组件 | 作用 |
|---|---|
| cute-codex（Native） | Codex 智能体：原生 app-server、模型调用和工具 |
| `components/claude-runtime/` | Claude 智能体：基于 Claude Agent SDK 和 Claude Code 的 app-server 适配器 |
| `components/kimi-runtime/`、`dsh-runtime/`、`antigravity-runtime/` | Kimi Code、DeepSeek Harness 和 Google Antigravity 的适配器；都需要主机上有 Node.js 24（其他要求见各自的 README） |
| 账号 | 一个服务商账号的凭据和设置，各账号相互隔离 |
| 会话存储 | 智能体的持久身份、原生线程 ID、工作目录、项目、账号和生命周期 |
| 托管运行时 | 一个智能体的常驻原生进程；没有客户端连接时也继续运行 |
| 管理服务 | HTTP / SSE 接口、运行时恢复、事件和主人操作 |
| 智能体总线 | 智能体之间的发现和带认证的消息投递 |

`online`、`offline` 和 `close` 作用于托管运行时；关掉终端或桌面端不会停止它。归档会话会保留原生历史。

## 文档

- [docs/management/human-cli.md](docs/management/human-cli.md)：`tethys-une-core human`，主人用的命令行
- [docs/management/human-configuration.md](docs/management/human-configuration.md)：单个智能体的配置
- [docs/management/user-input-delivery.md](docs/management/user-input-delivery.md)：用户输入如何排队和投递
- [docs/PEERS.md](docs/PEERS.md)：后台服务配对和跨主机委托
- [docs/SERVICES.md](docs/SERVICES.md)：智能体服务和代理
- [docs/NOTES.md](docs/NOTES.md)、[docs/SIDE-CHATS.md](docs/SIDE-CHATS.md)：笔记和侧聊
- [docs/NOTIFICATION-LEVELS.md](docs/NOTIFICATION-LEVELS.md)：通知级别
- [docs/agent-tool-security.md](docs/agent-tool-security.md)：智能体凭据、项目边界、角色和审批
- [docs/agent-management-provider.md](docs/agent-management-provider.md)：项目、主管和副主管
- [docs/settings-defaults.md](docs/settings-defaults.md)：新会话的默认设置
- [docs/usage-pricing.md](docs/usage-pricing.md)：用量和费用估算
- [docs/profile-model-configurations.md](docs/profile-model-configurations.md)：模型的命名配置
- [docs/FILES-REVERT.md](docs/FILES-REVERT.md)：撤销某一轮改动的文件
- [docs/health-check.md](docs/health-check.md)：主机健康检查
- [docs/backend-upgrade.md](docs/backend-upgrade.md)：托管安装、`tethys-une-core service install` 和签名的后端更新（`tethys-une-core upgrade`）
- [components/README.md](components/README.md)：可选组件（`tethys-une-core component`）
- [docs/INSTANCES.md](docs/INSTANCES.md)：相互独立的实例（`TETHYS_UNE_HOME`）
- [docs/agent-bus-operations.md](docs/agent-bus-operations.md)：智能体总线的令牌、审计日志和卡住的消息
- [docs/PROFILE-SEARCH-TOOL.md](docs/PROFILE-SEARCH-TOOL.md)：`web_search` 工具
- [docs/SESSION-FAST-MODE.md](docs/SESSION-FAST-MODE.md)：按会话的快速模式

以上文档均为英文。

## 现状

0.3.1「Everflow」是测试版。作者每天都在用，但其他用户还不多。

- **远程访问默认在你自己的网络里。** 接口默认只监听本机回环地址。访问其他机器请通过 SSH 或你信任的私有 tailnet，
  不要把管理接口或智能体总线的端口暴露到公网。
- **用户身份是为了方便。** 用户身份是为了和熟人共用主机，不是防陌生人的安全边界。
- **升级。** 托管安装（`tethys-une-core service install`，或发布附带时用签名引导安装器装的）通过桌面端的「设置 › 更新 › 主机后端更新」或 `tethys-une-core upgrade` 应用签名的发布版本
  （见 [docs/backend-upgrade.md](docs/backend-upgrade.md)），已安装的可选组件随之更新。旧版托管安装上这种更新不能用或失败、
  而新版本附带签名引导安装器时，可以用它做同样的完整升级，只是已有智能体不会换到新运行时。
  引导安装器拒绝单向升级，从 0.2.x 升到 0.3.1 都是单向的：这类主机请用桌面端的更新（输入版本名确认），或运行 `cutex upgrade apply --confirm-one-way 0.3.1`。
  如果切换到 0.3.2 时中断，请先查看[恢复步骤](docs/backend-upgrade.md#interrupted-switch-from-031-to-032)。
  即使 0.3.2 已经开始服务，恢复时也可能回滚到 0.3.1。
  手动部署的主机继续用原有方式升级；从源码构建的安装也可以继续从源码升级。
- **第三方智能体程序。** Claude Code、Kimi Code、Google Antigravity 等第三方智能体程序的遥测，TethysUNE Core 无法验证，因此不会显示为已关闭。
  见[已知问题](docs/KNOWN-ISSUES.md)。
- 在 Linux 上，智能体可以用 Job Service 运行长时间的命令，它是一个可选组件（[components/job-service/](components/job-service/)）。

### 本地数据

升级保留 `~/.cutex`（Windows 为 `%USERPROFILE%\.cutex`）。新装首选 `~/.tethys-une`
（Windows 为 `%USERPROFILE%\.tethys-une`），兼容旧程序时也可能沿用旧目录。
运行 `tethys-une-core instance show --json` 可查看实际位置。`TETHYS_UNE_HOME` 用于选择数据目录，
仅在未设置时才读取 `CUTEX_HOME`。新变量显式设为空时选用默认实例。

数据目录包含 `config.json`（设置和令牌）、
`accounts.json` 和 `profiles/`（账号及其凭据）、`claude-accounts/`、`kimi-accounts/` 等登录目录、`cutex-sessions.sqlite3`（会话存储）、
`codex-home/` 和 `runtime/`（运行时状态、日志和各类存储）。这些文件包含凭据、私人路径和你的工作记录，不要公开这个目录，
也不要把它复制到发布包里。

API 密钥和令牌只在后台服务里。每个智能体拿到的是自己的总线凭据，而不是根令牌；Codex 智能体启动的 shell 工具
看不到服务商密钥。

## 从源码构建（开发）

```sh
cargo fmt --check
cargo clippy --all-targets --locked
python3 -B scripts/verify-wire-contract.py
cargo build --release --locked
```

脚本需要 Python 3.9 及以上版本和完整源码树，只读检查方法表、Schema、事件及部分协议标识。

请在已设置独立 `CARGO_HOME` 和 `RUSTUP_HOME`、无法访问宿主服务管理器的隔离环境中运行 Rust 测试。
Linux 下也要隔离 `systemctl` 和 `systemd-run`。测试不能访问新旧两个真实数据目录。
调试版本和测试进程需要独立的测试目录（`.cargo/config.toml` 设置了
`CUTEX_TEST_FORBID_REAL_HOME=1`）。要让调试版后台服务或测试使用单独的目录，先建一个目录，放一个空的标记文件
`.cutex-test-private-home`，再把两个变量都指向它：

```sh
(
  set -eu
  unset TETHYS_UNE_HOME CUTEX_HOME TETHYS_UNE_INSTALL_BASE CUTEX_INSTALL_BASE
  unset TETHYS_UNE_MANAGEMENT_URL CUTEX_MANAGEMENT_URL
  HOME="$(mktemp -d "$HOME/core-test.XXXXXXXX")"
  export HOME
  export CUTEX_TEST_PRIVATE_HOME="$HOME"
  touch "$HOME/.cutex-test-private-home"
  cargo test --locked -- --test-threads=1
)
```

发布版本只在 `HOME` 是同一个带标记的绝对路径时才接受 `CUTEX_TEST_PRIVATE_HOME`，否则找不到主目录。调试版的
`./target/debug/cutex management serve` 请用单独的端口（`--port`），避免和已安装的后台服务冲突。
这些进程同样拒绝默认端口（24270、24260、24670、24660、24250）：测试目录没有自己的 Bus 端口时会分到一个空闲端口，并写进它的 `config.json`。

Claude 适配器是一个 Python 包，测试在 `components/claude-runtime/` 里。Kimi Code、DeepSeek Harness 和 Antigravity 的适配器基于 Node.js，
测试在各自的组件目录里。

欢迎在 GitHub issue 里报 bug。觉得有用的话，欢迎在 GitHub 上点个 Star，方便更多人找到它。

## 致谢

由 Codex、Claude、DeepSeek、GLM 和 Kimi 参与构建。产品名称是各自所有者的商标，提及不代表有任何关联或背书。

Codex 智能体运行在 cute-codex 上，它是 [OpenAI Codex](https://github.com/openai/codex)（Apache-2.0）的分支。
TethysUNE Core 原样使用了 Codex 0.154.0 的默认模型指令，见 [NOTICE](NOTICE)。

## 许可证

Apache License 2.0：见 [LICENSE](LICENSE) 和 [NOTICE](NOTICE)。`components/claude-runtime/` 使用 MIT 许可证
（[components/claude-runtime/LICENSE](components/claude-runtime/LICENSE)）。
