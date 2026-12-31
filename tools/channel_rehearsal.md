# TethysUNE 0.3.1 双仓离线演练

[核验脚本](channel_rehearsal.py) 在本地只读检查后端、桌面的新旧四个仓库快照。它不会联网、生成密钥、签发、推送、解包到磁盘或运行包内程序。0.3.0 从未发布，桥接版是 0.3.1（后端和桌面同版本）。适用于准备桥接版、核对留守仓，以及在副本里模拟 0.3.2。通过只说明交给脚本的快照、计划和可选回执一致。发布仍需真实旧客户端冷升级、匿名复核和主人批准。

## 执行

在隔离 Linux 环境使用 Python 3.11 以上和系统安装的 `/usr/bin/minisign`。从后端源码根执行。输入须冻结为只读目录，运行期间不得替换文件。把信任计划和输出放到快照以外。

```bash
python3 -I -B tools/test_channel_rehearsal.py -v
python3 -I -B tools/channel_rehearsal.py plan.json snapshot > graph.json
python3 -I -B tools/channel_rehearsal.py plan.json snapshot --receipts responses.json > checked.json
```

首次出错即退出非零，查看 JSON 的 `error`，修正副本或签发输入，再从空缓存复核。退出零才可使用结果。保留计划摘要、核验脚本提交号、采集时间及输出。输出中 `files` 每项列出仓名、tag 或分支相对路径、URL、父节点、平台、大小和摘要。有独立签名时还列出签名路径与通过的公钥 ID，签名文件另有一行。镜像别名按已验文件和签名分别逐字比对，标记 `identicalTo`。`history` 里的证据没有线上 URL。`steps` 检查相邻版本，`routes` 按最低可升版本列出每个后端前驱到目标的路径。中间跳需另备明确的固定版本安装入口，不能直接点击默认更新。0.3.2 演练中旧仓目标仍为 0.3.1，升级成功后才在新仓继续。

[离线测试](test_channel_rehearsal.py) 用合成小归档和仅限单元测试的摘要标记走四仓图，用 [Rust 既有公开向量](../src/upgrade/minisign.rs) 另测真实验签及篡改拒绝。正式 CLI 始终调用 minisign 验签，拒绝测试标记。不要把测试公钥、示例值、源码导出的未签索引或私有套件放进正式计划。

## 准备快照

在 `snapshot/` 下分别建 `cutex/`、`tethys-une-core/`、`cutex-desktop/` 和 `tethys-une/`。仓名精确对应组织 `senxiu-official`。每个仓独立放原字节，禁止链接、重打包、改签名里的 URL 或从对侧补读。

| 相对路径 | 内容 |
| --- | --- |
| `<tag>/<asset>` | 对应 Releases 下载路径的原字节，按需并排放 `<asset>.minisig`。归档只检查目录和指定程序，组件适配器还比对根下的 `external-runtime.json`。 |
| `release/README.md` | 各仓 release 分支。桌面再放 `README.zh-CN.md`、`docs/install/AGENT-INSTALL.md`、`docs/known-issues.json`。 |
| `latest.json` | 桌面匿名 API 原文，含 tag_name、draft、prerelease、assets 中每项的 name 与 size。后端若提供 latest 也放入，须指人读版。 |
| `history/<原件 SHA-256>/<文件名>` | 每个被替代的历史签名索引及其同目录签名，文件名保持 index.json、modules.json 或 portraits.json。索引指向的旧包仍放原 tag。当前索引只能从当前 tag 读取。 |

后端保留 `channel-release/channel.json`、`channel-components/index.json`、各版 `cutex-<版本>/manifest.json`、相应签名、全平台程序对、Native、可选和固定组件、各版本引导器自验链。显式桥接指针 tag 必须是 `cutex-0.3.1`，也可省略。即使别处清单同字节，[旧端 stage](../src/upgrade/stage.rs) 仍会拒绝其他 tag。程序和 Native 缺 tag 时按机器标签查找，组件缺 tag 时按 `component-<名>-<版本>` 查找。桥接版再放机器标签的能力清单及签名，人读 `v0.3.1` 放相同程序包、清单、引导器、签名及签过的 SHA256SUMS。附加签发件用下述 extra 明列。

桌面 `v0.3.1` 仅放一套 `cutex-desktop-0.3.1-<平台>` 包，Linux x64 用 tar.gz，Windows x64 和 macOS 两架构用 zip。每包和 SHA256SUMS 各有签名。顶层目录与去掉扩展名的包名一致。辅助标签含 `modules-release`、`portrait-collections`、`desktop-appearance-v1` 和 `fonts-zh-1`。模块、肖像集按已签索引里的实际 URL 读取，资源归档由已签索引或外观证明绑定。签名 URL 依赖另一仓时停止，交发布负责人确认独立可用的签发输入，禁止本地改文。外观证明按每个历史客户端内置原件的摘要查 `appearance-<摘要>.json` 和签名。字体按旧客户端固定的 87,826,432 字节与 SHA-256 核验。

## 独立信任计划

先用已发行客户端的内置公钥、受支持版本表、历史签发记录和候选回执建立计划，再交给另一人核对。各公钥仅填 Base64 公钥行，按产品隔离。不要从待核仓自动建立信任，也不要把密钥文件、账号信息或带临时查询参数的下载地址放进快照。以下是格式示意，数字、版本和占位字符串都须替换。脚本只接受稳定的三段数字版本、40 位小写提交和 64 位小写摘要。

```json
{
  "schema": 1,
  "keys": {"core": ["后端公钥行"], "desktop": ["桌面公钥行"]},
  "originalIds": {"core": 101, "desktop": 102},
  "core": [
    {
      "version": "0.2.1", "sequence": 10, "commit": "旧提交",
      "manifestSha256": "旧清单摘要", "platforms": ["linux-x64", "windows-x64"],
      "bootstrap": {}, "bootstrapException": "示例。换成结束支持的依据及替代入口"
    },
    {
      "version": "0.3.1", "sequence": 11, "commit": "桥接提交",
      "manifestSha256": "桥清单摘要", "capabilitiesSha256": "能力清单摘要",
      "platforms": ["linux-x64", "windows-x64"],
      "bootstrap": {"linux-x64": "Linux 引导器摘要", "windows-x64": "Windows 引导器摘要"}
    }
  ],
  "desktop": {"0.3.1": "桌面 SHA256SUMS 文件本身的摘要"},
  "sites": {
    "cutex": {"defaultBranch": "release", "components": ["旧索引摘要", "当前索引摘要"]},
    "tethys-une-core": {"defaultBranch": "release", "components": ["旧索引摘要", "当前索引摘要"]},
    "cutex-desktop": {
      "defaultBranch": "release", "issues": "已知问题摘要",
      "packs": ["旧仓模块索引摘要"], "collections": ["旧仓肖像索引摘要"],
      "appearance": ["外观证明摘要"]
    },
    "tethys-une": {
      "defaultBranch": "release", "issues": "已知问题摘要",
      "packs": ["新仓模块索引摘要"], "collections": ["新仓肖像索引摘要"],
      "appearance": ["外观证明摘要"]
    }
  }
}
```

- `core` 按前驱顺序列全最老支持版、最新 0.2.x、受支持引导器版本、中间跳、回退版和桥接版。最高历史水位必须入列。逐版列出全部平台和仍支持的引导器。缺引导器时填写具体 `bootstrapException`，桥接版 Linux 和 Windows x64 不允许缺项。程序清单声明的 Native 与组件按原件全量展开，不能从源码猜平台。
- `components`、`packs`、`collections` 各按序号递增，最后一项是当前签名索引，历史同序同文只列一次。要验证水位，须列入全部受支持历史水位及原件。历史组件通道仅接受演练工具中指定的旧签名标签，且必须早于首个官方 public-stable 快照，不允许倒退。撤回包也要保留，禁止推荐。索引与清单重合的组件同版本同平台不能换包。
- `appearance` 列全所需证明。各仓可加 `"extra": {"标签/资产": {"sha256": "原件摘要", "signed": true}}`，补入其他发包附件、机器标签、历史帮助、组件 README 或必须长期访问的地址。无独立签名的历史文档使用 false，仍需摘要。两仓静态共用依赖须放相同路径和字节。辅助索引内有各自仓名，分仓登记。
- 演练下一版时同时在 core 末尾和 desktop 增加 0.3.2，保留 0.3.1 所有材料。新仓另放 `cutex-0.3.2`、`v0.3.2`、新程序名和新指针，后端副程序仍为 cutex-mcp。次版引导器命名待正式确认。可选短命令不参与包验收。

## 匿名读回与主人操作

`--receipts` 接收主人或发布线独立采集的脱敏记录。按 graph.json 中每个非空 URL 提供一行，键用原始请求 URL。仓库键为上述四个仓名。示例只展示一仓一行，完整核验缺一即停。

```json
{
  "repositories": {
    "cutex-desktop": {"slug": "senxiu-official/cutex-desktop", "id": 202, "defaultBranch": "release", "signing": false}
  },
  "responses": {
    "https://api.github.com/repos/senxiu-official/cutex-desktop/releases/latest": {
      "status": 200, "sha256": "冷读响应摘要", "redirectOrigins": [],
      "etag": "返回的 ETag", "ifNoneMatch": "原样回发的 ETag", "recheck": 304, "cachedSha256": "对应缓存摘要"
    }
  }
}
```

四仓 ID 互异，改名后新仓承接各自原 ID，仅新仓有签发权限。记录各跳 HTTPS origin，不含路径、查询参数、认证信息或非默认端口。下载最多五跳，限 github.com、objects.githubusercontent.com 和 release-assets.githubusercontent.com。latest 和已知问题须直接 200，并在静止窗口用同一个 ETag 重验得到 304，核缓存字节。其余 URL 只需前三个响应字段。内容发生变化则重新冻结再采集。脚本验证记录的一致性，采集真实性由执行人负责。

1. 主人先备份最后完整通道及原签名，记录旧仓 ID、默认分支、旧指针与索引水位、Actions 引用、发布和资产 ID、可恢复材料。先在隔离副本演练恢复，验证全部支持前驱与例外，再安排窗口。
2. 仅主人在窗口改名为新仓并在同组织重建两个旧名仓。核对默认分支、工作流仓身份、跨仓调用、签发输入与回执，旧仓禁用签发。恢复 release 分支、标签、Releases 和所有附属资产，单推分支不会恢复附件。
3. 只在新仓签发一套桥接字节。遵守既有跨产品顺序，先备齐桌面资源、包和签名，完整读回后才公布桌面正式版为 latest。再核后端程序、引导器、Native 和组件，随后核清单、能力、索引和人读版，最后更新 channel-release。辅助标签不得抢 latest。新仓逐件读回通过后才按相同顺序镜像旧仓原件。不要给人读同名包二次签发。
4. 独立匿名采集两侧，复跑带回执检查。分别断开另一仓，用真实最老支持版、最新 0.2.x、桌面 0.2.12 和全部旧引导器空缓存验证。覆盖显式旧源、镜像与离线来源、组件冷下载、固定版本、接管、中断、回退、新仓下一跳。逐平台核实包内默认源、签名身份、自验、启动与用户状态。macOS 须经主人实机确认。
5. 任一缺件、验签失败、同序异文或身份不符，停止开放指针和 latest。保留现场，优先恢复最后完整旧通道，并复核已经观察到高水位的客户端，禁止直接降序覆盖。若已产生新写入须由主人决定恢复方式。验完才归档留守仓，归档后再匿名读回，长期保留。

脚本不证明清单外的历史资产无遗漏，不复刻客户端全部 schema、逐文件安装及迁移策略，也不验证真实工作流权限、签名身份、用户数据、进程、网络或安装结果。缺正式支持表、已签原件、实机或独立读回时，对应验收项标待验。
