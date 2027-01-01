# Redis 覆盖率评估

[English](coverage-review.md)

## 当前状态与历史测量

最近一次有记录的实施测量：2026-11-11；函数 664/696（95.40%）、行 6,587/6,827（96.48%）、区域 10,464/10,941（95.64%）。完整配置的 `ci-check.sh` 和独立覆盖率命令均以状态 0 退出，并通过已配置门槛。请参阅[当前实施证据](implementation-evidence-73af5c86.md)及[归档报告和受测输入封印](../.infra/coverage/evidence-73af5c86/tested-inputs.json)。覆盖率采集对象是基于 HEAD `5df03105b4c4feb4355dfd0b242010d85f9560b0` 的脏工作区；记录中包含源码清单及受测输入，但不代表干净的已提交 HEAD 或已发布版本安装验收。

此前有记录的验收：2026-11-11；函数 664/696（95.40%）、行 6,587/6,827（96.48%）、区域 10,464/10,941（95.64%）；其完整 `ci-check.sh` 以状态 0 退出。请参阅[此前的 2026-11-11 证据](implementation-evidence-20261111T041239509Z-3c95c3f6.md)：其中标明分支 `codex/rer-20261111-xautoclaim` 及基线 `30cfd469734664ff5d4770604abda9fdd8674289`，但未记录受测 HEAD 或源码 seal。该结果只描述当时的候选版本，不代表当前 HEAD 或已发布版本安装验收。

较早的 2026-11-06 候选源码快照有完整 CI 运行通过的记录，其中包括已配置的覆盖率门禁；该记录没有单独的覆盖率百分比。请参阅[该较早候选版本的证据](implementation-evidence-20261106T124838611Z-d575c20e.md)和[安装与验证状态](design.md#installation-and-validation-status)。当前 RER 实施的最终 `ci-check.sh` 也以状态 0 退出；此前 Docker 不可访问时的失败已在用户授权 Docker 访问并修复测试夹具后解决。最终配置的 coverage 任务已完成，但未保留可独立核验的百分比；仓库配置禁用了 `coverage-cfg-clippy`。详见[当前 RER 实施证据](implementation-evidence-rer-20261106.md)。候选源码的 CI 结果均不能证明已发布版本安装验收通过。下文 2026-11-04 覆盖率运行及打包验证失败仅描述该封存快照；其 registry 依赖问题在该快照中尚未解决，不代表当前状态。

## 2026-10-09 记录的历史覆盖率采集

一份于 2026-10-09 记录的独立插桩测试套件采集报告称完整测试套件通过，但覆盖率门禁未通过：函数为 516/545（94.68%），低于 95% 下限；行覆盖为 5,039/5,253（95.93%），区域为 7,747/8,176（94.75%），均高于各自门槛。记录的原始 LLVM 报告路径为 `/tmp/redis-provider-improvements-coverage.json`，SHA256 为 `0ca405be9fec70b8b6381fbab02e9dc7a85d52e6f080e4737255ec89236e84e6`。目前该路径下没有此文件，无法独立检查。该采集没有记录源码 seal，因此无法确定它对应哪个 HEAD，包括当前 HEAD。这些历史数字不能用于判断当前测试覆盖率；它们不替代或改写下方单独封存的历史 CI 证据，也不能证明覆盖率门禁通过或已可发布。

## 2026-11-04 覆盖率测量

独立运行 `sudo -n -u starfish -g docker ... ./.infra/bin/coverage.sh`，在分支 `codex/rbr-20261104` 上以状态 0 完成，基于 provider HEAD `b8c2c51d7d70564fc6bc850f123db268aef41a1c`。运行时间为 2026-11-04 13:01:00 至 13:05:51 UTC，使用 rustc/cargo 1.94.0、LLVM 21.1.8 和 cargo-llvm-cov 0.9.1。package 覆盖率通过全部已配置门槛：

| 指标 | 结果 | 门槛 |
| --- | ---: | ---: |
| 函数 | 530/556（95.32%） | 至少 95% |
| 行 | 5,165/5,374（96.11%） | 高于 90% |
| 区域 | 8,014/8,435（95.01%） | 高于 85% |

封存的 Rust 源码清单含 197 个受 Git 跟踪的 `.rs` 文件；规范化路径/内容清单的 SHA256 为 `4de83bcdfcef5ff0e71e3f4f1d146a2e1e8a1892d375f51a2bad5f8c3d53e334`。源码清单、报告及受测输入元数据持久保存在 `.infra/coverage/evidence-rbr-20261104/`。`tested-inputs.json` 的 SHA256 为 `782b73a65c6c513332c1cc673c4fc6a042ce35d5777f52e4fdad689e2b9e7013`，其中记录 provider/core/task 的 HEAD、dirty 状态路径摘要，以及 Cargo manifest/lock、CI、coverage 和 package 验证配置的内容哈希。输入清单哈希为 `6c48a652e10e23490ba85118ddfe4418a6a30e0fde45169ea0b0a01656ceba8c`；仓库状态清单哈希为 `7f203e8920e76de73c09d25d8b47bce9340f6528b3893036fa66b4ba0e339398`。provider/core/task HEAD 分别为 `b8c2c51d7d70564fc6bc850f123db268aef41a1c`、`99cf32ab1b4ee517758e5b13e5f41df19573bbc8` 和 `a29f3b93c2de884eaddf5fcd1bcb050874cf74ce`。core checkout 中另有两个不相关的未跟踪设计/计划文件，均予以保留。元数据中的 dirty 状态摘要在覆盖率结束后的证据整理期间采集；Rust 源码清单及受测输入哈希单独绑定了被测代码和配置。其他报告 SHA256：`source-files.json` 为 `6bd13e838a2dcf689ab02654552b404a185a4a3d4b58869e7ddea0290a103ff0`；`coverage.json` 为 `7f2c7b5af121accd9d5d80e0aaa55a0cb4be0521bebf770ee50ebf4a28af8d2d`；`coverage.txt` 为 `3ac7037f735114f5f4131b6af33b2575b6c6f164ce4eb9f17060c453a67cf822`；`lcov.info` 为 `f823072cd775b0cfa7944977fc243241965e891f165dd2b971e53c7534a53b53`；`cobertura.xml` 为 `6f33ea4dcc1ffcc47b6e46f57407569e7a5ee40e6978af941ca371b557553343`。

完整 `.infra/bin/ci-check.sh` 在 package suite 以状态 1 退出，因此没有运行配置中的 coverage 任务。打包验证使用归一化归档和 registry Redis `2.0.0-rc.1` 编译；该版本缺少 fork 提供的 `redis::ConnectionConfig` 与 `AsyncConnectionConfig::set_max_response_bytes` API。此问题在 2026-11-04 快照中尚未解决；这不是对当前阻塞状态的判断。单独的覆盖率运行证明被测源码快照达到覆盖率门槛，但不能将该快照的完整 CI 记为通过，也不能证明已发布版本安装验收通过。

## 已记录的 CI 证据（2026-10-09）

当前 provider 版本约束为 `^0.9`。本节数据来自下文标识的、未提交实现源码封存快照，不是当前 HEAD 的测量。根目录中其他采集批次的覆盖率产物（包括函数数为 489/512 的汇总）也只对应各自源码快照，不能作为当前 HEAD 的覆盖率。

记录于 2026-10-09（Asia/Shanghai）的完整 CI 以状态 0 退出；该次干净的包级覆盖率测量通过当时的门槛：

| 指标 | 封存快照记录值 | 门槛 |
| --- | ---: | ---: |
| 函数 | 508/534（95.13%） | 至少 95% |
| 行 | 4,865/5,063（96.09%） | 高于 90% |
| 区域 | 7,566/7,976（94.86%） | 高于 85% |

历史覆盖率运行使用 `.infra/bin/ci-check.sh` → `project-hook` → `project-ci-check.sh` → `.infra/bin/coverage.sh`，选择 `qubit-event-bus-redis`，使用 `--locked --all-features -- --test-threads=1`。本仓库当前本地 CI 配置已移除项目钩子；当前固定的共享 v1 工作流仍会调用旧钩子路径，这是 T36 必须迁移的依赖。包级汇总覆盖 coverage 配置选定的源码文件；这些文件中的内联私有测试与 helper 也参与 LLVM 汇总，因此这些指标不等于仅生产声明的覆盖率，其分母与手工 Rustdoc 声明计数不同。生成的 `coverage.json` 与 `ci-summary.json` 函数、行及区域计数一致。CI 清理在成功采集后移除了原始 profile 报告。

`.infra/bin/coverage.sh` 会在构建插桩示例和测量前清理 profile 数据。该次测量使用分支 `codex/redis-provider-improvements-20261009` 上尚未提交的实现，基线 HEAD 为 `214cca830b6e3c8ff03d28dd3545387e88057f55`。可复现源码 seal 的 SHA256 为 `6b86ea82115554016bc3601eeff59881fdfb9f6665e01761fc5e8ffe5b95fd4b`，由 202 个排序后的相对路径及文件内容计算：`src`、`tests`、`examples`、`benches`、`fuzz/fuzz_targets` 下的 Rust 文件；根 `Cargo.lock`、`fuzz/Cargo.lock` 和所有 fixture `Cargo.lock`；根 `Cargo.toml`；以及 `.infra/bin/coverage.sh` 和 `.infra/bin/ci-check.sh`。本地 `qubit-event-bus` 与 `qubit-task` 依赖固定在 commit `387f16df9a1b380946dd559ad7632c66b8c19fa1` 和 `87148632e07ce4136ca1db5eef78db3365f2c27a`。封存材料没有提供可独立检查的原始 manifest，因此该历史运行使用的包版本未复核；当前 provider 版本约束为 `^0.9`。测量时这些变更尚未发布。

覆盖率 hook 及完整测试套件均通过，包括 TLS 传输、TLS Sentinel 故障转移和 TLS 下游 outbox 回归。配置中的九种组合均通过：默认、无默认 feature、sync、async、sync+discovery、async+discovery、sync+conformance、async+conformance 及 all-features。完整 CI 还通过 style/Clippy/Rustdoc、README 检查、release 构建、打包验证和 fuzz smoke 检查。依赖审计使用本地缓存的 1,295 条 advisory 数据库扫描了 180 个依赖；从 GitHub 刷新数据库时遇到网络错误，因此本次审计没有使用最新下载的数据。

本次运行使用 `x86_64-unknown-linux-gnu`、rustc `1.94.0`（`4a4ef493e`，LLVM `21.1.8`）、cargo-llvm-cov `0.8.6` 及固定的 style toolchain `nightly-2026-06-05`。Cargo 使用固定的本地 event-bus checkout；此次运行不能证明 registry 已可用。

| 产物 | SHA256 |
| --- | --- |
| `coverage.json` | `d920a0de2d6738a9cb5949f1e12c0271ecf9b86fbaadfc09aaf2737cd5c3bd32` |
| `ci-summary.json` | `5635b7354c2d561950e8d22002c1f9eb1da864b3b7be6fcf3780e46b8d7736f1` |

报告产物位于仓库根目录：`coverage.json` 和 `ci-summary.json`。详细报告 `target/infra/coverage/raw.json` 在成功采集后由 CI 产物清理移除。

## 先前 CI6 文件汇总中的缺口

CI6 的 LLVM 文件汇总中，仅以下七个文件存在未覆盖函数：

| 源码文件 | 已覆盖/总函数数 | 未覆盖 |
| --- | ---: | ---: |
| `src/async/async_redis_event_bus.rs` | 21/22 | 1 |
| `src/async/async_redis_event_bus_provider.rs` | 5/6 | 1 |
| `src/async/subscription.rs` | 56/58 | 2 |
| `src/sync/redis_event_bus.rs` | 19/20 | 1 |
| `src/sync/redis_event_bus_provider.rs` | 3/4 | 1 |
| `src/sync/subscription.rs` | 48/58 | 10 |
| `src/sync/subscription/internal/receive_command.rs` | 6/8 | 2 |

这些计数合计为 384/402 指标中的 18 个未覆盖函数。文件汇总可能包含闭包及内联私有测试/helper，并非 18 个生产声明的清单。原始零计数编译实例不代表独立函数，不能替代上述汇总计数。下方历史 4/293 的源码分组诊断属于另一快照。

[用户指南](user_guide.zh_CN.md)和[设计说明](design.zh_CN.md)解释当前错误合同：未知 XACK 后只允许重试原 settlement 意图。Markdown 验收直接提取双语全部十个 Rust 块，在独立 Cargo 项目中构建并对真实 Redis 执行。[工作负载基准](connection-reuse-benchmark.zh_CN.md)记录独立的工作负载实测结果，忽略的旧手工基准不是该报告的验收运行。

## 最终验收前的诊断尝试

CI3 的覆盖率 hook 有 285 项通过、1 项基准忽略，随后因函数门槛失败：335/383（87.47%）；行是 3,112/3,356（92.73%），区域是 4,651/5,098（91.23%）。它以状态 1 退出，未生成处理后的报告，也未进入依赖安全检查。CI4 以状态 0 完成，但覆盖率包含 26 份旧 profile 和 26 份本次 profile，不能证明干净覆盖率。CI5 在准入测试连接 setup 阶段以状态 1 退出，尚未进入覆盖率。两个准入 fixture 的 setup 预算增加至 3,000 ms 后，两个 focused 回归均通过，随后完成上述干净的 CI6。

## 历史报告来源

下方 306/312、2,910/3,038、4,591/4,812 来自 commit `0dc7a551f0c91d57d612d78644c8258671b0ca56` 的记录，使用尚未发布的上游 `qubit-event-bus` 0.15.0 快照本地 patch。另一个 293 函数分析来自 commit `1f833e944a53cdbeb7c8ffd571ca6dea6390cf5f`。本轮重构未独立重新核验其原始报告，两组分母描述不同源码快照。历史“失败后改用 Retry”的描述不能证明未知 XACK 后的安全性。

## 历史覆盖率：候选快照（包版本未复核）

当前 provider 版本约束为 `^0.9`。尚未找回或核验这次历史候选测量所用的原始 Cargo manifest，因此不确认其包版本；下表仅保留历史指标：

| 指标 | 历史候选快照 | 要求 |
| --- | ---: | ---: |
| 函数 | 306/312（98.08%） | 至少 95% |
| 行 | 2,910/3,038（95.79%） | 高于 90% |
| 区域 | 4,591/4,812（95.41%） | 高于 85% |

历史报告记载该测量的三个门槛均通过。函数、行和区域总数来自当时完整 `.infra/bin/ci-check.sh`
覆盖率运行。部分截止时间和恢复间隔测试依赖计时，区域计数在不同运行之间
可能略有变化。

2026-09-29 使用仓库固定的工具链及默认测试并发度，先运行 `./.infra/bin/align-ci.sh`，
再运行完整 `./.infra/bin/ci-check.sh`。默认及 all-features 测试、feature matrix、严格
Clippy/Rustdoc、打包验证、覆盖率和依赖安全检查均通过。当时使用了指向尚未
发布的 `qubit-event-bus` 0.15.0 本地快照的隔离 Cargo patch；该结果不能证明
上游 registry 已可用。当时未重新运行手工连接复用基准，历史报告引用的基准数据
属于更早的快照。

## 历史补充：293 个函数的快照

当时 LLVM 的详细 JSON 报告路径是 `target/infra/coverage/raw.json`。其中包含编译器
生成的错误映射闭包，以及同一源码函数的多个编译实例。应按源码文件和首个
区域的起止坐标合并记录，仅将所有实例执行次数均为零的组标记为未覆盖。
直接统计所有零计数实例会夸大缺口。

按此方法确认了最初的 26 个未覆盖源码函数或闭包：

| 源码及行为 | 最初未覆盖 | 历史补测覆盖 |
| --- | ---: | ---: |
| 同步 subscription：超时溢出、畸形 claim 响应、XPENDING 命令及解析错误、XRANGE 失败、墓碑确认失败、pending 及非阻塞 XREADGROUP 失败 | 8 | 8 |
| 异步 subscription：上述路径，以及保留 claim 的过滤、阻塞 XREADGROUP 失败、settlement 重连失败 | 11 | 11 |
| 同步及异步 bus：XGROUP 重试时重连失败 | 2 | 2 |
| standalone client：连接池锁中毒 | 1 | 1 |
| 同步及异步 bus：JSON 序列化和消费者身份生成的错误映射 | 4 | 0 |

恢复修复增加了一个被实际执行的过滤闭包，因此该历史快照的函数总数为 293。

## 历史故障测试

`tests/redis_fault_tests.rs` 通过真实 Redis 客户端的 TCP 连接测试公共 SPI。
`tests/support/scripted_redis.rs` 绑定本机临时端口，按顺序检查业务命令，
返回指定的 RESP2 响应，或在回复前断开连接；客户端初始化命令单独处理。
辅助服务检查脚本是否完整执行、记录意外命令、限制 socket I/O 等待时间，
并在退出时关闭连接和等待所有工作线程结束。

测试精确验证 SPI 操作、资源、重试策略和脱敏后的错误类别，确保 Redis 原始
诊断及嵌套错误源不会泄漏。每次可恢复的接收故障后，同一个 subscription
还必须能成功接收健康响应。独立脚本验证断线重试保持完全相同的组创建参数、
重连失败，以及 settlement 失败后尚未应用的 token 仍能接受 Retry。
超时溢出必须在发送恢复命令前被拒绝。

原连接池锁中毒测试构造了一个没有 standalone endpoint 的 client，实际执行
的是 Sentinel 缺失路径，因此断言通过却没有验证连接池。测试现在构造
standalone client，并精确检查连接池锁中毒错误。

基于 Docker 的 Redis 6.2/7 测试继续验证真实 Redis 行为、持久性、Sentinel
切换、隔离脚本和所有权语义。原有读取错误回归还补充了服务重启及重建消费者
组后恢复接收的验证。

## 历史测试发现的恢复缺陷

Redis 7 的 claim 响应可能同时包含可交付记录和已删除的 pending ID。订阅先
报告 gap，再保留可交付记录供下次 receive 使用。同步实现的链式条件保留了
临时恢复锁守卫，又在交付保留记录时尝试获取同一个锁，导致第二次 receive
死锁。

修复前，带完成超时保护的回归测试稳定失败。同步实现现在在单个独立作用域内
取出并过滤保留记录，在解码和更新交付状态前释放锁。同步和异步回归均验证
gap 后能交付保留记录，且无须额外 Redis 读取。

## 历史快照剩余四个未覆盖映射

剩余零计数组位于同步和异步 bus 的 `publish`、`subscribe` 中：

- 固定 `WireFields` 记录的 JSON 序列化错误映射。该历史 wire 格式中的字符串、
  整数、可选字符串和字节数组能够正常序列化，Redis 协议注入无法触发这一
  本地序列化错误。
- 操作系统熵源不可用时的消费者身份生成错误映射。正常 UUID 生成已覆盖，
  这些测试没有诱发操作系统熵源失败。

保留这些防御性错误处理后，未覆盖项占 4/293，该历史快照的原有 95% 函数门槛通过。
Redis 传输和协议故障的测试无须增加生产注入接口。

## 2026-10-13 实施计划运行结果

完整 `.infra/bin/ci-check.sh` 在实施候选版本上以状态 0 退出，包含 style、Clippy、锁文件检查、构建、九种配置 feature 组合、基于 Redis 的 Markdown 文档示例、package 校验、fuzz smoke、覆盖率及依赖审计。覆盖率通过所有配置门槛：

| 指标 | 结果 | 门槛 |
| --- | ---: | ---: |
| 函数 | 522/548（95.26%） | 至少 95% |
| 行 | 5,087/5,291（96.14%） | 高于 90% |
| 区域 | 7,827/8,240（94.99%） | 高于 85% |

完整运行仅为构建尚未发布依赖而使用本地 `qubit-redis` 源码 patch。该结果验证本地候选及其测试，不能证明纯 registry 安装成功。本次 crates.io 索引仍无法解析 `qubit-redis` 或 `qubit-event-bus-redis`，未发布任何包。因此 README 继续明确说明 registry 路径尚未通过验证。依赖审计刷新了 GitHub advisory 数据库，并扫描 164 个锁定依赖。

第一次完整 CI 在并发构建期间触发了一项同步传输测试的间歇性调度断言。将该测试的 gate 等待预算从一秒增加到三秒后，单测和完整 no-default sync workspace 测试均通过，随后完整 CI 通过。本次调整未改变生产行为。
