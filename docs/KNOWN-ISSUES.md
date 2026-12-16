# macOS Apple silicon distribution notes

The Cutex daemon and available runtime archives for Apple silicon are signed with the Cutex release key. Their executables use ad-hoc macOS code signatures. This release has not been notarized by Apple.

A browser download may carry the macOS quarantine attribute. Gatekeeper can block installation or first launch. Verify the downloaded archive and its signature before proceeding. When macOS offers **Open Anyway** in **System Settings → Privacy & Security**, use it for that verified item. For a command-line executable, you can first inspect the exact file with `xattr -p com.apple.quarantine /absolute/path/to/cutex`. If the attribute is present and you have verified the file, remove it from that file with `xattr -d com.apple.quarantine /absolute/path/to/cutex`. Apply this only to an individual artifact you verified.

# macOS Apple 芯片发行说明

面向 Apple 芯片的 Cutex 后端与可用运行时归档使用 Cutex 发布密钥签名。程序采用 macOS 即席代码签名。本发行版尚未经过 Apple 公证。

浏览器下载可能带有 macOS 隔离标记，Gatekeeper 可能阻止安装或首次启动。请先核验归档和签名。如果「系统设置 → 隐私与安全性」显示「仍要打开」，可对已经验证的项目使用该选项。对于命令行程序，可用 `xattr -p com.apple.quarantine /absolute/path/to/cutex` 查看该文件的标记。如果标记存在且文件已经核验，可用 `xattr -d com.apple.quarantine /absolute/path/to/cutex` 只移除这个文件的标记。

[Apple Support — Safely open apps on your Mac](https://support.apple.com/en-us/102445)


# Known issues — 0.2.6

> **0.2.6 upgrade boundary:** after 0.2.6 starts, rollback to 0.2.5 is unsupported. Keep a complete, consistent offline backup from before upgrading and the upgrade-run backup. The old 0.2.5 managed backup excludes personal-assistant and schedule stores; preserve consistent snapshots separately for data created by 0.2.6. Older rollback instructions below describe earlier release boundaries.
>
> **0.2.6 升级边界：**0.2.6 启动后，不支持退回 0.2.5。请保留升级前完整且一致的离线备份和升级程序备份；旧版备份不含个人助理与任务日程存储，0.2.6 新增数据须另留这两份存储的一致快照。下文旧版回退步骤仅描述更早的版本边界。


For cutex 0.2.6, the public Native runtime is 0.172.0-r70. On Linux it requires a capable system `bwrap`, `pidfd_open` (Linux 5.3 or newer), and a host policy permitting sandbox startup. It does not bundle bubblewrap. AppArmor restrictions on user namespaces can prevent transparent TCP proxy startup. Missing capabilities refuse startup without silently weakening sandboxing.


# Known issues — cutex 0.2.4

## Worker records require the new backend

The new `worker` service runtime is stored in the service registry. Older versions
cannot read these records. This release therefore declares a one-way record-format
boundary. Keep a backup and explicitly confirm the upgrade; do not downgrade a store
containing worker registrations to an older backend. Removing user records to force a
downgrade is not an upgrade or recovery procedure.

## External model transport failures

Runtime recovery fixes do not establish or resolve the cause of model failures with
no HTTP response. Check host connectivity and provider status before retrying.

## Host and phone availability

This release provides Windows x64 and Linux x64 hosts. macOS is a desktop client.
No public phone app is included; cutex-mobile remains a separate private dependency.

## Manual return to 0.2.3

On a manual return to 0.2.3, dismissals still waiting to apply are not applied there; dismiss those rows again in that version. The records are retained and used again after returning to 0.2.4.
