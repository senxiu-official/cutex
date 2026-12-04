# Known issues — cutex 0.2.7

The public batch provides Windows x64 and Linux x64 host packages with Native 0.172.0-r74.
On macOS, Cutex Desktop connects to a compatible remote host running cutex. The local macOS backend and Native runtime will be available after the fix.

macOS 目前仅提供 Cutex Desktop，用于连接运行 cutex 的兼容远端主机。macOS 本地后端和 Native 运行时将在修复后提供。

## One-way upgrade from 0.2.6

Upgrading cutex 0.2.6 to 0.2.7 crosses a one-way data migration. Older backends cannot read
staged images, attachment records, appearance fields, or personal assistant roles written by 0.2.7.
The managed updater blocks rollback across this boundary. Keep a complete, consistent offline
backup from before the upgrade and retain the upgrade backup. To return to 0.2.6, restore the
pre-upgrade data together with the matching 0.2.6 binaries. See the [backend upgrade guide](backend-upgrade.md).

cutex 从 0.2.6 升至 0.2.7 会跨过单向数据迁移。旧版无法读取 0.2.7 写入的图片暂存、附件记录、外观字段或个人助理角色。托管更新器会阻止跨越这条边界的回退。升级前请保留完整且一致的离线备份，并保留升级备份。如需退回 0.2.6，请一并恢复升级前的数据和对应的 0.2.6 程序。详见[后端升级指南](backend-upgrade.md)。

## Linux Native sandbox requirements

The Linux Native 0.172.0-r74 package requires system bubblewrap (`bwrap`), `pidfd_open`
(Linux 5.3 or newer), and a host policy that permits sandbox startup. AppArmor rules that block
user namespaces can prevent transparent TCP proxy mode from starting.

## Job Service and NCI remote jobs require Linux

Job Service remains Linux-only. Job Service 0.1.2 cannot read records written by 0.1.3 that
contain unconfirmed jobs. Keep a backup and avoid downgrading that store.

## Phone pairing and push notifications unavailable

Phone pairing and mobile push require a publicly available mobile app.

<details>
<summary>Older versions</summary>

The upgrade from cutex 0.2.5 to 0.2.6 was also one-way. The 0.2.5 managed backup excluded
personal assistant and schedule stores. See the [0.2.6 changelog](../CHANGELOG.md#026-beautiful-world)
for that boundary.

</details>
