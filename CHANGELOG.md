## 0.3.1 "Everflow"

0.3.1 is the first public release of TethysUNE Core 0.3. Version 0.3.0 was prepared but never released: its files are on the Releases page, but no update channel ever offered it, and it should not be installed. 0.3.1 contains everything below.

0.3.1 是 TethysUNE Core 0.3 的首个公开版本。0.3.0 已准备好但从未发布：发布页上有它的文件，但没有任何更新渠道提供过它，请不要安装。下面列出的内容都包含在 0.3.1 里。

### Added

- In the desktop's built-in browser, agents can answer page dialogs, read long pages in parts, edit fields, locate page elements, and upload or download files for their current task, when the desktop version supports these actions.
  桌面版本支持时，智能体可以在桌面内置浏览器中应答网页对话框、分段读取长页面、编辑输入框、定位页面元素，并为当前任务上传或下载文件。
- In a delegation, an agent can ask to be woken when a process exits, a file changes, an HTTP service on this host that it is allowed to check responds, or a command it starts finishes, and host settings limit how many such commands run at once and for how long.
  在委托中，智能体可以设定在进程退出、文件变化、本机上获准检查的 HTTP 服务响应或其启动的命令结束时被唤醒；主机设置可限制此类命令的同时运行数量和最长运行时间。
- Project memory keeps a version history, so the owner can compare, undo or permanently forget a change, and reverting an agent can also restore the memory topics it changed.
  项目记忆保留版本历史，主人可以对比、撤销或永久遗忘某次修改；回退智能体时也可以一并恢复它改动过的记忆条目。
- From an account, the owner can archive its agents in one batch and undo that, preview what deleting the account will cancel, revoke or release, and delete the account together with its archived agents.
  主人可以在账号中一次归档其下的智能体并可撤销，预览删除账号时将取消、撤回或释放的内容，并将账号与其已归档的智能体一并删除。
- A Claude agent can move to another Claude subscription account after a completed turn, and Codex accounts that reach the same service can be grouped so that an agent switches to another endpoint in its group after the owner confirms what is carried over.
  Claude 智能体可在一轮结束后切换到另一个 Claude 订阅账号；连接同一服务的 Codex 账号可以分组，主人确认要带过去的对话内容后，智能体即可切换到组内的其他接口。
- When forking an agent, the owner can choose its model and reasoning effort and how often the fork is reminded of its source, and can dismiss or restore that reminder later.
  分叉智能体时，主人可以选择模型和推理强度，并设定提醒分叉来源的频率；之后也可关闭或恢复这一提醒。
- Runtime cleanup shows which agents or earlier upgrades keep a version and can discard those undo records, a runtime installed from Getting started can be uninstalled there, archived agents can be included in a runtime upgrade on request, and Getting started sets up Google Antigravity step by step.
  运行时清理会说明哪些智能体或之前的升级保留着某个版本，并可放弃这些撤销记录；从「开始使用」安装的运行时可在原处卸载；运行时升级可按需包含已归档的智能体；「开始使用」可分步检测并配置 Google Antigravity。
- After an ordinary session is deleted, cutex removes its Native directory once nothing references it and no generated images or history remain, and storage cleanup can preview Native caches and backups of old reverts by category before removing them.
  删除普通会话后，若其 Native 目录不再被引用且没有剩余的生成图片或历史，cutex 会自动回收该目录；存储清理还可按类别预览 Native 缓存和较早回退的备份，确认后再删除。
- Personal assistants receive authorized messages from agents and from assistants on your paired hosts, an offline assistant is started to read them, and a pairing between two of your own hosts can be upgraded in place with consent on both hosts or have its own-host settings reverted.
  个人助理可以接收来自智能体和配对主机上其他个人助理的已授权消息，离线的个人助理会被启动来读取；两台自有主机之间的配对可在双方同意后原地升级，也可撤销已应用的自有主机设置。
- For desktops too old to upgrade the backend themselves, a bootstrap installer for Windows x64 and Linux x64 (systemd user services) installs TethysUNE Core 0.3.1 on a host without cutex data (the backend only, not the Codex runtime or the desktop) or upgrades a managed install on the release channel when the upgrade can be rolled back; it refuses a one-way upgrade, which includes every upgrade from 0.2.x, so update those hosts in the desktop's Settings › Updates › Host backend updates or with `cutex upgrade apply --confirm-one-way 0.3.1`. It is signed with minisign, not with a Windows code signature, so verify its `.minisig` before running it and expect a SmartScreen prompt on Windows.
  为桌面版本太旧、无法在应用内升级后端的用户新增引导安装器（Windows x64、使用 systemd 用户服务的 Linux x64）：在还没有 cutex 数据的主机上安装 TethysUNE Core 0.3.1（只装后端，不装 Codex 运行时和桌面），或在可回退时升级 release 通道上的托管安装；它拒绝单向升级，而从 0.2.x 升级都是单向的，这类主机请在桌面的「设置 › 更新 › 主机后端更新」中升级，或运行 `cutex upgrade apply --confirm-one-way 0.3.1`。它使用 minisign 签名，没有 Windows 代码签名，运行前请先验证 `.minisig`，Windows 上会出现 SmartScreen 提示。
- When an API key is added, the host can check it before it is saved and show the provider's balance when the provider reports one; a custom gateway is checked only at a public HTTPS address it reaches without a proxy.
  添加 API key 时，主机可在保存前验证密钥，服务商提供余额时一并显示；自定义网关只在无需代理即可访问的公开 HTTPS 地址上验证。

- The backend is now called TethysUNE Core. After installation, `tethys-une-core` runs the same installation as `cutex` (existing `cutex` commands and scripts keep working without a warning), and an optional short command `tethys1` is added when that name is free. Fresh installs use the data directory `~/.tethys-une` (Windows `%USERPROFILE%\.tethys-une`) and `TETHYS_UNE_HOME`; upgrades keep `~/.cutex`, `CUTEX_HOME`, the existing services and the scheduled task. The program files, release asset names and MCP keys keep their `cutex` names in 0.3.1.
  后端更名为 TethysUNE Core。安装后，`tethys-une-core` 与 `cutex` 运行同一套安装（原有的 `cutex` 命令和脚本继续可用，不提示弃用）；名字未被占用时还会加一个可选的短命令 `tethys1`。全新安装使用数据目录 `~/.tethys-une`（Windows 为 `%USERPROFILE%\.tethys-une`）和 `TETHYS_UNE_HOME`；升级则保留 `~/.cutex`、`CUTEX_HOME`、原有服务和计划任务。0.3.1 的程序文件、发布资产名和 MCP 键仍沿用 `cutex`。
- An opt-in quota guard for Claude subscription agents pauses an agent at its next tool call when its account reaches the agent's threshold (default 98%) of the 5-hour window, and resumes it after that window resets; weekly windows never trip it. While the agent is paused, a light request every 50 minutes keeps its prompt cache warm (on by default once the guard is on), and its running subagents stop at their next tool call. With the Claude runtime in this release set, the guard reads the 5-hour window while a guarded agent is in a turn, and otherwise from the stored usage reading.
  新增可选的额度守卫，适用于 Claude 订阅账号的智能体：账号用量达到该智能体设定的 5 小时窗口阈值（默认 98%）时，智能体会在下一次工具调用时暂停，等这个窗口重置后再恢复；周窗口不会触发。暂停期间每 50 分钟发一次轻量请求保持提示缓存（开启守卫后默认开启），正在运行的子智能体会在下一次工具调用时停止。配合本发布组合中的 Claude 运行时，守卫在受守护的智能体执行一轮时读取 5 小时窗口，其他时候使用已保存的用量读数。
- When the owner allows it in an assistant's settings, a personal assistant can work with the agendas, memos and recurring schedules of the projects in its scope, change the settings, runtime and pause state of members there and rename them, and read the host's backend update status. Permanently deleting a memo or a schedule waits for the owner's approval. An assistant reads the quota of every local account by default, and the owner can exclude accounts.
  在主人于个人助理设置中允许后，个人助理可以处理其范围内项目的议程、备忘和定期日程，修改这些项目中成员的设置、运行时和暂停状态并为其改名，还能查看主机的后端更新状态。永久删除备忘或日程要等主人批准。个人助理默认可以读取所有本机账号的额度，主人可以排除指定账号。

### Improved

- Messages, Stop requests and interrupts that the owner sends are recorded and acknowledged before the agent's session is free, so the desktop gets a receipt quickly even while the host is busy, although delivery to the agent still waits for it.
  主人发送的消息、停止和中断请求会先记录并回执，无需等待智能体会话空闲；主机繁忙时桌面也能很快收到回执，但投递给智能体仍要等它空闲。
- Delegation lists, scheduling, delivery checks and host summaries reuse indexed and cached reads, idle Claude and Native agents cause less background work, and workspace Git status no longer opens untracked files.
  委托列表、调度、投递检查和主机摘要改用索引和缓存读取；空闲的 Claude 与 Native 智能体后台开销更低；工作区 Git 状态不再打开未跟踪文件的内容。
- Agent pauses show who paused the agent and why, and a delegation sent to a paused agent says who paused it and what happens when the agent is resumed.
  智能体暂停会注明由谁暂停及原因；发给已暂停智能体的委托会说明由谁暂停，以及恢复后如何处理。
- Paired hosts apply their hourly limits on incoming delegations, messages and wakes per sending agent instead of per host, and a delegation held back by the receiver's limit shows that limit and when capacity frees up.
  配对主机按发送方智能体（而非整台主机）分别计算收到的委托、消息和唤醒的每小时限额；被接收方限额挡住的委托会显示该限额以及何时腾出名额。
- Host settings can turn off routine notices to agents about members going online, offline or restarting, runtime setting changes and service changes, and edits to several services by the same actor arrive as one notice.
  主机设置可关闭发给智能体的例行通知（成员上线、下线、重启，运行设置变更和服务变更）；同一操作者对多个服务的修改会合并为一条通知。
- Deleting a Claude session moves all of its history, including tasks, file history and copies under other accounts, into the recovery copy, and restoring the session brings it back.
  删除 Claude 会话时，其全部历史（包括任务、文件历史和其他账号下的副本）都会移入恢复副本，恢复会话时一并还原。
- Runtimes that cutex starts turn off the telemetry, error reporting, vendor self-update and non-essential background requests they allow, keep Claude settings that were chosen explicitly, and report a telemetry status that reads "could not be verified" where cutex cannot confirm it.
  cutex 启动的运行时会关闭其允许关闭的遥测、错误上报、厂商自更新和非必要后台请求，保留在 Claude 中明确选择的设置，并报告遥测状态；无法确认时显示「未能验证」。
- Agent runtimes start with .NET first-run changes off, so an agent's first `dotnet` command no longer adds to the user's PATH or creates a development certificate, and .NET telemetry is off; values already set in the host's environment take precedence, and PATH entries added earlier are not removed.
  智能体运行时启动时关闭 .NET 首次运行的改动：智能体第一次运行 `dotnet` 不再修改用户 PATH 或创建开发证书，并关闭 .NET 遥测；主机环境中已设置的值优先，此前已加入 PATH 的条目不会被清理。
- On new installs, archiving an empty session no longer deletes it permanently and workflows do not resume automatically after a restart; existing installs keep their settings.
  新安装的主机上，归档空会话不再将其永久删除，工作流在重启后也不再自动恢复；已有安装保留原设置。
- Claude Opus 5.6 appears in Claude model lists and usage pricing, and a project can set its Ultrafast policy per account for Native agents.
  Claude Opus 5.6 已加入 Claude 模型列表和用量计价；项目可以按账号为 Native 智能体设定 Ultrafast 策略。

- Paired hosts can show each other's display appearance through the directories they are authorized to read, and a peer directory shows account names only between pairings confirmed as the same owner.
  配对主机可以通过已授权读取的目录显示对方的外观；只有确认属于同一主人的配对之间，对方目录才显示账号名。
- Account views show only public endpoint addresses and no longer reveal private gateway paths.
  账号视图只显示公开的接口地址，不再显示私有网关路径。
- Project role guidance, notices, help and terminal displays call the members who help a Director manage a project Deputies; tool fields, operation values and command spellings keep `operator`.
  项目角色说明、通知、帮助和终端显示改称协助主管管理项目的成员为副主管（Deputy）；工具字段、操作值和命令写法仍保留 `operator`。
- `tethys-une-core service install` can register the services of a manual installation that has not been run yet.
  `tethys-une-core service install` 可以为尚未运行过的手动安装注册服务。
- Delegation delivery, session listings, history reads, peer messages and recovery hold host-wide locks for shorter periods, so a busy host answers the owner's actions with less waiting.
  委托投递、会话列表、历史读取、配对主机消息和恢复流程占用主机级锁的时间更短，主机繁忙时对主人操作的响应等待更少。

### Fixed

- On Linux hosts with systemd user services, upgrades, new installs and `service` commands no longer stop with `missing EnvironmentFiles`: systemd leaves that line out when the list is empty, and TethysUNE Core now treats a missing line as an empty list.
  在使用 systemd 用户服务的 Linux 主机上，升级、全新安装和 `service` 命令不再因 `missing EnvironmentFiles` 中止：列表为空时 systemd 不输出这一行，TethysUNE Core 现在把缺少这一行视为空列表。
- On Fedora and other distributions that ship a drop-in for every user service, service mode is no longer refused: a `*.conf` file directly in a type-level `service.d` directory is allowed when it and every directory above it are owned by root and not writable by group or others. Drop-ins for the TethysUNE Core units themselves, symbolic links and anything a user can write are still refused, the error names the drop-in, and every verified service property is still checked.
  在 Fedora 等为所有用户服务提供 drop-in 的发行版上，不再拒绝服务模式：类型级 `service.d` 目录里的 `*.conf` 文件，只要它和上面每一级目录都归 root 所有、组和其他用户不可写，就允许。TethysUNE Core 自身服务单元的 drop-in、符号链接以及用户可写的文件仍会被拒绝，报错会点名该 drop-in；所有被核对的服务属性照常检查。
- On Linux, securing the notes, owner pins and several other databases no longer drops SQLite's locks, which could let two writers use the same database at once.
  在 Linux 上，为笔记、主人置顶等数据库设置私有权限时不再丢失 SQLite 锁；此前可能导致两个写入方同时使用同一数据库。
- Kimi accounts stay signed in after a failed or concurrent token refresh, unless Kimi itself rejects the refresh token.
  Kimi 账号在令牌刷新失败或并发刷新后保持登录，除非 Kimi 明确拒绝该刷新令牌。
- Claude agents are woken for every background task that completes, count resumed subagents correctly, and retry a stalled queued message once after five idle minutes.
  Claude 智能体会为每个完成的后台任务被唤醒，正确统计恢复后的子智能体；排队消息停滞时，会在空闲五分钟后重试一次。
- Closing a delegation that was never delivered to another host now reaches that host instead of waiting behind the undelivered request.
  关闭一条尚未送达其他主机的委托时，关闭请求不再卡在未送达的创建请求之后，而会发往该主机。
- A terminal can be closed while its input is backed up, and input to a full terminal queue is refused instead of blocking.
  终端输入积压时也能关闭终端；输入队列已满时会拒绝新的输入，而不再阻塞。
- Usage checks for Google Antigravity accounts use the account's own proxy.
  Google Antigravity 账号的用量查询改用该账号自己的代理。
- A notice waiting to ride along with an idle Claude agent is reported with its stage after 60 seconds and stops holding the owner's later messages back after 120 seconds, and the desktop can show the stage at which a delivery is waiting.
  空闲 Claude 智能体上等待随行投递的通知卡住 60 秒后会报告所在阶段，120 秒后不再挡住主人后续的消息；桌面可以显示投递停在哪一步。
- Delegation results that a Claude agent received just before its runtime restarted are confirmed from the adapter's saved receipts when matching receipts exist; results without one stay unconfirmed and are not sent again.
  Claude 智能体的运行时在确认前重启时，若适配器保存了对应回执，已收到的委托结果会据此完成确认；没有回执的结果仍为未确认，也不会重发。
- When a host cannot read its authentication store, paired devices and relay connections are no longer treated as revoked: event streams pause until the credentials can be checked again, and relay leases are kept.
  主机暂时读不到认证存储时，不再把已配对设备和中继连接当作已撤销：事件流暂停，等凭据能重新验证后恢复，中继租约也会保留。
- An upgrade refuses to switch to an incomplete copy of the prepared release.
  升级时如果准备好的版本副本不完整，会拒绝切换。

### Known issues

- After an agent switches to another endpoint through a same-service group, it cannot be forked or reverted for now, although its full history stays readable and the conversation can continue.
  智能体通过同一服务分组切换到其他接口后，暂时不能分叉或回退，但仍可查看完整历史并继续对话。
- In Claude Code processes that cutex starts, features that rely on remote feature flags (remote control, channels, file transfer in some connectors, automatic skill and plugin sync) are affected; run Claude Code on its own when you need them.
  cutex 启动的 Claude Code 进程中，依赖远端功能标志的功能（远程控制、channels、部分连接器的文件传输、技能和插件自动同步）会受影响；需要时请在 cutex 之外单独运行 Claude Code。
- Removing a leftover session directory in storage cleanup deletes the whole directory, including generated images and other history that the recovery copy may not contain.
  在存储清理中手动删除残留的会话目录会删除整个目录，包括生成的图片和其他历史，恢复副本不一定包含这些内容。
- A rollback to an earlier release is refused while messages the owner sent have been received but not yet delivered, or while delegation controls the owner issued are unresolved; keep this release running until they settle.
  若主人发送的消息已接收但尚未投递，或主人发出的委托控制尚未完成，回滚到较早版本会被拒绝；请让本版本继续运行，直到这些操作结束。
- `tethys-une-core service install` and new installs clear `TETHYS_UNE_HOME` and `CUTEX_HOME` in the default instance's service units, so a data directory chosen through the systemd user environment (environment.d) or launchd no longer applies to the services; use an independent instance for a different directory.
  `tethys-une-core service install` 和新安装会在默认实例的服务单元里清除 `TETHYS_UNE_HOME` 和 `CUTEX_HOME`，因此通过 systemd 用户环境（environment.d）或 launchd 指定的数据目录不再对服务生效；需要别的目录时请使用独立实例。
- Before rolling back to 0.2.10 or earlier, let pending merged service-change notices be delivered, and keep a consistent offline backup of the data directory from before the update.
  回滚到 0.2.10 或更早版本前，请先让待投递的合并服务变更通知送达；升级前请保留数据目录完整一致的离线备份。
- On Fedora, masking `10-timeout-abort.conf` with a symbolic link to `/dev/null` in `/etc/systemd/user/service.d/` makes service mode refuse to install or start, and the error names that path; remove the mask.
  在 Fedora 上，如果在 `/etc/systemd/user/service.d/` 里用指向 `/dev/null` 的符号链接屏蔽了 `10-timeout-abort.conf`，服务模式会拒绝安装或启动，报错会点名这个路径；请删除这个屏蔽链接。
- After a refused `service install`, fix the reported cause, then run `cutex service uninstall` and `cutex service install`. Running `service install` again reports success but leaves the services not enabled.
  `service install` 被拒后，先处理报错指出的原因，再依次运行 `cutex service uninstall` 和 `cutex service install`。直接再次运行 `service install` 会显示成功，但服务没有启用。
- Install and manage service mode on the host itself, not inside a container or a rootless user namespace, where file ownership cannot be checked.
  请在主机本身上安装和管理服务模式，不要在容器或无 root 的用户命名空间里操作，那里无法核对文件所有者。

### Upgrade notes

Back up the data directory offline before updating. Every update from 0.2.x to 0.3.1 is one-way: confirm it by typing the release name in Settings › Updates › Host backend updates, or run `cutex upgrade apply --confirm-one-way 0.3.1`; returning to 0.2.x requires restoring that backup. After the update, `tethys-une-core` and `cutex` both work, and an existing installation keeps its data directory, service names and scheduled task. New sessions default to Native 0.177.3-r86 and Claude runtime claude-r83. By default, after an in-app full upgrade, idle agents on an older runtime are moved to the new one in small batches; existing agents keep their runtime only when Settings › Updates › Host backend updates › Upgrade existing agents is set to Don't upgrade, or when the bootstrap installer performs the upgrade.

升级前请离线备份数据目录。从 0.2.x 升级到 0.3.1 都是单向的：请在「设置 › 更新 › 主机后端更新」中输入版本名确认，或运行 `cutex upgrade apply --confirm-one-way 0.3.1`；退回 0.2.x 须恢复这份备份。升级后 `tethys-une-core` 和 `cutex` 都可以使用，已有安装保留原数据目录、服务名和计划任务。新会话默认使用 Native 0.177.3-r86 和 Claude 运行时 claude-r83。默认情况下，应用内完整升级后，运行时版本落后的空闲智能体会分批换到新运行时；只有在「设置 › 更新 › 主机后端更新 › 升级已有智能体」选择「不自动升级」，或用引导安装器升级时，已有智能体才保留原运行时。

## 0.2.10 "Beautiful World"

### Runtime installation

Fixed a channel mismatch that prevented public installations from downloading runtimes such as Antigravity (Gemini), DeepSeek and Kimi. The official component feed accepts its existing signed channel label and retains signature verification and rollback protection. Update the backend before retrying the runtime installation.

### Performance and reliability

- Message delivery reads the intended recipient’s pending messages from an indexed snapshot. Busy workspaces spend less time waiting for a shared write lock.
- Batched quota checks reduce repeated database queries when several accounts reach a limit together.
- Native and Claude keep stable parts of model requests in a consistent order to improve prompt cache reuse. Native removes redundant instructions when resuming compatible threads.
- Improved recovery of Claude child sessions and history after interruptions.

### Upgrade notes

Back up the data directory offline before updating. Existing sessions retain their assigned runtimes. The default versions for new sessions are Native 0.177.3-r79 and Claude r75.

Job Service 0.1.5 writes version 4 state when it archives completed jobs. Job Service 0.1.3 cannot read that state. Keep a backup of the entire Job Service data directory and avoid downgrading an updated store.

## 0.2.9 "Beautiful World"

- The scheduler backs off when a continuation route is denied. Owner message admission now runs after releasing the AskStore lock. These changes reduce repeated checks and lock contention on those paths.
  调度器在续接路由被拒绝后退避重试。处理主人消息时，先释放 AskStore 锁再进行准入判断，减少这些路径上的重复检查和锁竞争。
- With Native 0.177.3-r77, eligible accounts can select GPT-6.3 Astra. DeepSeek profiles pass request image budgets to Native.
  搭配 Native 0.177.3-r77，具备模型权限的账户可选择 GPT-6.3 Astra。DeepSeek 配置会将请求图片预算传给 Native。
- Claude keeps messages queued while tool approval is pending. ACP sessions can reconnect after the service restarts. Interrupted turns retain their interruption status.
  Claude 在等待工具审批时保留排队消息。服务重启后可重新连接 ACP 会话，中断的轮次保留中断状态。
- This release targets Windows x64 and Linux x64. Before upgrading, save a consistent offline backup of your data and settings.
  本版提供 Windows x64 和 Linux x64 构建。升级前请离线备份完整数据与设置。

## 0.2.8 "Beautiful World"

Keeps Claude message delivery responsive while the adapter recovers receipts. Reduces management CPU use and fixes Director handoff and initial session loading.

修复 Claude 收据恢复期间的消息积压，降低管理服务 CPU 占用，并修复主管交接和会话首屏加载。

## 0.2.7 "Beautiful World"

Adds macOS Apple silicon release builds, ordered image delivery and personal assistant communications. Ships Native 0.172.0-r74, Claude r66, DSH r6 and Kimi r5. Job Service uses the original signed 0.1.3 package.

新增 macOS Apple 芯片构建、有序图片投递与个人助理通信。配套 Native 0.172.0-r74、Claude r66、DSH r6 和 Kimi r5，Job Service 复用原签 0.1.3。

## 0.2.6 "Beautiful World"

Adds personal assistants and recurring tasks, project controls and delivery recovery. Includes Native 0.172.0-r70 and Claude claude-r59. Job Service 0.1.3 is reused without changing its signed bytes. Existing agents retain their selected runtime.

**One-way upgrade from 0.2.5:** after 0.2.6 has started, rollback to 0.2.5 is unsupported. Keep a complete, consistent offline backup from before the upgrade and the upgrade-run backup. The old 0.2.5 managed backup does not contain personal-assistant or schedule stores. Preserve consistent snapshots of those stores separately when keeping data created by 0.2.6.

新增个人助理与定期任务、项目控制和投递恢复改进。提供 Native 0.172.0-r70 与 Claude claude-r59；Job Service 0.1.3 复用原始签名文件。已有智能体保留所选运行时。

**从 0.2.5 开始的单向升级：**0.2.6 启动后，不支持退回 0.2.5。请保留升级前完整且一致的离线备份，以及升级程序生成的备份。旧版 0.2.5 的内建备份不包含个人助理和任务日程存储；保留 0.2.6 新增数据时，还须单独保留这两份存储的一致快照。

# Changelog

## 0.2.5 "Beautiful World" (2026-11-23)

- Preserves ordered owner input through interruption and recovery. Uncertain deliveries remain visible, and resend is offered only when the host can prove an input was not sent.
  在中断和恢复过程中保留用户输入的原始顺序；投递结果未确认时保留可见记录，仅在主机能够确认尚未发送时提供重发。
- Admits pending notes at new-turn boundaries with bounded work and explains missing delivery or read evidence without blocking turns.
  在新轮次开始时以有界处理接收待投递便条，并说明缺失的投递或已读证据，保持轮次可用。
- Improves Linux runtime process supervision and recovery while preserving the detected user service-manager environment.
  改进 Linux 运行时进程监管与恢复，并保留已检测到的用户服务管理器环境。
- Before manually returning to 0.2.4, stop all stock Native and Claude scopes with 0.2.5 and verify they are empty or collected.
  手动退回 0.2.4 前，先用 0.2.5 停止全部 stock Native 和 Claude scope，并确认已经清空或回收。
- Includes Job Service 0.1.3 with explicit follow-up disposition. After that disposition is saved, Job Service 0.1.2 cannot read the store; retain a backup and do not downgrade the component.
  提供 Job Service 0.1.3 和明确的后续处理结束记录；保存该记录后，Job Service 0.1.2 无法读取存储，请保留备份并不要降级该组件。
- Includes Native 0.169.0-r65 and Claude claude-r55. Existing agents retain their selected runtime.
  提供 Native 0.169.0-r65 和 Claude claude-r55；已有智能体保留运行时选择。

## 0.2.4 "Beautiful World" (2026-11-14)

- Adds authoritative disposal receipts for queued input and closes ended delegation requests as Stopped when dismissed, preventing stale actions and stuck deliveries.
  新增排队输入处置回执；放弃时将已结束的委托请求标记为已停止，避免失效操作和投递卡住。
- A row still sending after its fixed 60-second deadline becomes delivery-unconfirmed, allowing its delivery state to be checked before retrying.
  消息发送达到固定 60 秒期限仍未确认时，会转为投递未确认，重试前可先核对投递状态。
- Adds bounded filesystem read windows for large file views.
  新增分段文件读取接口，用于大型文件查看。
- Applies configured busy-wake timing to alarms.
  闹钟投递遵循配置的忙碌唤醒时机。
- Includes Native 0.167.0-r61 with connection retry handling and Claude claude-r48 with bounded transient retries, recovery of saved input and UTF-8 direct stdio output. Existing agents retain their selected runtime.
  提供改进连接重试的 Native 0.167.0-r61，以及支持有界临时故障重试、恢复已保存输入和 UTF-8 标准输出的 Claude claude-r48；已有智能体保留运行时选择。

- Known limitation: On a manual return to 0.2.3, dismissals still waiting to apply are not applied there; dismiss those rows again in that version. The records are retained and used again after returning to 0.2.4.
  已知限制：若手动退回 0.2.3，当时尚未执行完的放弃操作不会由旧版执行，请在旧版重新放弃相应行。记录仍会保留，回到 0.2.4 后继续使用。

## 0.2.3 "Beautiful World" (2026-11-13)

- Improves Claude runtime observation, exact process adoption and readiness after restart. A failed supplementary status probe no longer prevents delivery through a healthy runtime connection.
  改进 Claude 运行时观察、精确进程接管及重启后的就绪检查；补充状态探测失败不再阻止通过健康连接投递。
- Reconciles owner-carried result delivery using bound durable evidence, and fences late callbacks to their original reservation.
  使用绑定的持久证据核对随主人消息送达的结果，并将迟到回调限制在原预留内。
- Includes host capabilities for project memory, owner pins, background apps and Baidu Netdisk where supported by the corresponding API. Runtime identities, user permissions and credential handling remain enforced by the host.
  提供相应接口支持的项目记忆、要处理事项、后台应用及百度网盘主机能力；运行时身份、用户权限和凭据处理继续由主机校验。
- Adds the Claude claude-r46 component with adapter 0.8.14, Agent SDK 0.2.180 and bundled CLI 2.1.321. Existing agents retain their pinned runtime; Native 0.167.0-r60 and unchanged components remain available.
  新增 Claude claude-r46 组件，包含适配器 0.8.14、Agent SDK 0.2.180 和 CLI 2.1.321；已有智能体保留运行时固定版本，继续提供 Native 0.167.0-r60 及未变化的组件。

## 0.2.2 "Beautiful World" (2026-11-09)

- Filesystem root identity checks are cached; Git status uses its own worker pool and coalesces concurrent reads for the same repository. Other management requests remain available while Git is slow.
- Includes native 0.167.0-r60 and job-service 0.1.2, which reports observed process state while checking process identity. Claude claude-r40, DSH dsh-r3 and Kimi kimi-r3 retain their existing signed archives. Existing agents keep their selected runtime until explicitly upgraded.
- Owner message retries retain reserved notes when an uncertain prior send cannot be proven delivered.

- 文件系统根身份检查使用缓存；Git 状态使用独立线程池，同一仓库的并发读取合并处理。Git 较慢时仍可处理其他管理请求。
- 提供原生运行时 0.167.0-r60 和 job-service 0.1.2，后者在核对进程身份的同时报告观测到的进程状态；Claude claude-r40、DSH dsh-r3 和 Kimi kimi-r3 保持原有签名包。已有智能体保持所选运行时，直到明确升级。
- 主人重试消息时，若无法确认先前的发送是否投递，随带通知仍保持预留。

## 0.2.1 "Beautiful World" (2026-11-06)

- Agents can change their formal names while preserving identity and name history.
- Persistent browser scripting sessions, user layout memory and service idle sleep.
- Durable session, communication and usage stores move to SQLite. This update requires explicit one-way confirmation; retain an offline backup before upgrading.
- Message delivery, queued delegations, busy/idle turn handling and startup adoption are more reliable.
- Native 0.164.0-r59; optional Claude claude-r40 with bundled Python, DSH dsh-r3 and Kimi kimi-r3. DSH/Kimi adapters use separately installed upstream CLIs. Existing agents keep their pinned runtimes until explicitly upgraded.

- 智能体可改名，身份与名字历史保持不变；提供浏览器脚本会话、个人布局记忆及服务空闲休眠。
- 会话、通信与用量的持久状态迁入 SQLite；本次更新需明确确认单向升级，升级前请保留离线备份。
- 改进消息投递、排队委托、忙碌/空闲回合处理及启动接管。
- 原生运行时 0.164.0-r59；可选组件 Claude claude-r40（自带 Python）、DSH dsh-r3、Kimi kimi-r3。DSH/Kimi 的上游 CLI 需另行安装。已有智能体保持原来的运行时，直到明确升级。

## 0.2.0 "Beautiful World" (2026-10-29)

- Improves persistent agent communication, delegation and project services.
- Adds account-aware Profiles and runtime variants, native runtime 0.164.0 (r58),
  and Claude runtime claude-r32 with bundled Python and pinned dependencies.
- Kimi and DSH are experimental and are not included in the 0.2.0 binaries; available through a later public component update.
- Upgrading from 0.1.5 changes durable agent communication to format v2.
  This is a one-way update: older releases require an offline restoration;
  automatic rollback across the migration is unavailable.

- 改进持久化智能体通信、委托和项目服务。
- 支持按账户管理的 Profile 和运行时变体，提供原生运行时 0.164.0 (r58)，
  Claude 运行时 claude-r32 自带 Python 和固定依赖。
- Kimi 和 DSH 为实验功能，不包含在 0.2.0 二进制发行中，随后续公开更新提供。
- 从 0.1.5 升级会将持久化智能体通信改为格式 v2。
  这是不可自动回退的更新；使用旧版本前须先离线恢复数据。

- Kimi runtime limitations: Linux lacks the node-pty binding, so interactive terminal tools are unavailable; offline Glob/Grep require system ripgrep (`rg`).

## 0.1.5 "First Take" (2026-10-20)

- Owner devices: every new device bound to the owner is announced until you acknowledge it, actions that change who controls the host work only on the host or over SSH, and each device can be limited to chat or read. Claude agents: Side chats and forks while busy, waiting notes read at the start of every turn, context usage kept after reconnecting, a changed system prompt reaches resumed sessions (Claude runtime claude-r21). A cross-host message can wake the other agent when its host allows it. Home pages and remote close of a desktop live on the host; Profiles import from CC Switch; on Windows every agent runtime runs in its own Job object. A rollback never gives a limited device more rights. New agents start with this release's tools; idle agents move over after the update.
  主人的设备：每台新的主人设备都会通知，直到你确认；改变主机归属的操作只能在主机本机或通过 SSH 做；每台设备可限制为只聊天或只查看。Claude 智能体：侧聊和忙碌时分叉、每一轮开头读入待读留言、重新连接后保留上下文用量、恢复会话时使用更新后的系统提示（Claude 运行时 claude-r21）。主机允许时，跨主机留言可以唤醒对方的智能体。主页和远程关闭桌面保存在主机上；可从 CC Switch 导入 Profile；Windows 上每个智能体运行时放进自己的 Job 对象。回退不会让受限设备获得更多权限。新智能体使用本版本的工具，空闲的智能体会在更新后自动迁移。

## 0.1.4 "First Take" (2026-10-19)

- Claude agents: launch permission modes (Auto does not decide cutex approvals), Claude runtime claude-r19, context windows and effort levels from the runtime, repin to the selected Claude runtime from the app, skills import, subagent transcripts. Profile pictures, avatar themes and greetings are stored on the host; agents' pending requests are visible after reconnecting; approvals record who decided; proxy modes per Profile; agents can use browser tabs in the background. New agents start with this release's tools; idle agents move over after the update.
  Claude 智能体：启动时可选权限模式（「自动」不代替 cutex 审批）、Claude 运行时 claude-r19、上下文窗口和思考强度来自运行时、可在应用里迁到所选 Claude 运行时、导入技能、查看子智能体记录。Profile 头像、头像主题和开场白保存在主机上；重新连接后能看到智能体待处理的请求；审批记录由谁决定；Profile 可单独设置代理模式；智能体可在后台使用浏览器标签页。新智能体使用本版本的工具，空闲的智能体会在更新后自动迁移。

## 0.1.3 "First Take" (2026-10-17)

- New native runtime cute-codex 0.160.0-r52.3: under the Windows sandbox without administrator rights, commands work when PowerShell is the Microsoft Store version. Agent browser tools work in independent instances (non-default cutex homes); usage cost for models priced by their family (e.g. GLM-5.3 through a Claude account or a custom provider). New agents start with the new native and this release's tools; idle agents move over after the update.
  新的原生运行时 cute-codex 0.160.0-r52.3：Windows 免管理员沙箱下，商店版 PowerShell 也能正常运行命令。独立实例（非默认 cutex home）里的智能体可以使用浏览器工具；按模型系列估算用量费用（如通过 Claude 账号或自定义提供方使用的 GLM-5.3）。新智能体使用新的原生运行时和本版本的工具，空闲的智能体会在更新后自动迁移。

## 0.1.2 "First Take" (2026-10-17)

- The desktop's Auto mode uses Codex's automatic reviewer for escalations; Windows sandbox readiness and a one-click setup without administrator rights; copy a Profile to another host; precise in-app browser refusal reasons for agents; fixes: Windows API-key Profiles that could not start agents (repaired automatically), deleting agents that had been forked, previews of artifacts published under a label name. New agents start with this release's tools; idle agents move over after the update.
  桌面端的「自动」模式由 Codex 自动审批员处理越界操作；Windows 沙箱就绪检查与免管理员一键设置；Profile 可复制到其他主机；智能体能得到内置浏览器的具体拒绝原因；修复：Windows 上无法创建智能体的 API-key Profile（自动修复）、删除被分叉过的智能体、以名称发布的成果无法预览。新智能体使用本版本的工具，空闲的智能体会在更新后自动迁移。

## 0.1.1 "First Take" (2026-10-16)

- Optional components (claude-runtime, job-service on Linux) installed and updated on demand; the notification worker runs inside the Management API of managed installs; NCI remote jobs on Linux; Claude safety checks under full access can be granted once by the owner; delegation results are delivered once. New agents start with this release's tools; idle agents move over after the update.
  可选组件（claude-runtime；Linux 上的 job-service）按需安装并随后端更新；托管安装自带通知 worker；Linux 主机支持 NCI 远程作业；完全访问下的 Claude 安全检查可由主人批准一次；委托结果只投递一次。新智能体使用本版本的工具，空闲的智能体会在更新后自动迁移。

## 0.1.0 "First Take" (2026-10-15)

- First public release of persistent agent sessions and the managed host update channel.
  首个公开版本，提供持久智能体会话和托管主机更新频道。
