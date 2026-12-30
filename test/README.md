# Ripple 实验代码

在 Windows PowerShell 7 中进入 Ripple 根目录。需要 JDK 17、Python 3.10 或以上和 Maven。先打包当前项目，让实验获得最新的类文件和第三方依赖。

```powershell
mvn -DskipTests package
```

第三方依赖从服务端 Maven 发布包提取。临时编译文件、录制和实验输出可保存在 `test/target/`，该目录由项目既有的 `target/` 规则忽略。

- [JDBC 查询语句测试](jdbc-statements/)
- [ACK 锁管理测试](ack-lock/)
- [共享线程池测试](shared-thread-pool/)

## 1. JDBC 查询语句测试

```powershell
python .\test\jdbc-statements\verify_jdbc.py --output .\test\target\jdbc --operations 100000
```

`SqliteStatementProbe.java` 反复查询固定的三条 ACK 记录，比较 SQLite 驱动仍跟踪的语句数及进程内存。编译和内存采样工具、历史 SQLite 对照源码由 `ack-lock/` 提供。

## 2. ACK 锁管理测试

```powershell
python .\test\ack-lock\compare_mechanisms.py --output .\test\target\ack-mechanisms --repeat 3 --operations 500000 --sqlite-operations 10000
```

`AckBenchmark.java` 覆盖唯一 UUID、热点 UUID 和 SQLite 更新三种负载。

组别 A 使用原 JDBC 和原锁，B 使用已修复 JDBC 和原锁，C 使用已修复 JDBC 和分段锁，D 使用当前的动态锁。脚本使用 `ack-lock/baseline/original` 和 `ack-lock/baseline/fixed` 下的历史 SQLite 源码编译对照组。集群对照与业务回归使用本机端口。

```powershell
python .\test\ack-lock\compare_cluster.py --cases 3:2 --groups B,C,D --duration 20 --budget-gib 4 --output .\test\target\ack-cluster
python .\test\ack-lock\verify_business.py --output .\test\target\ack-business
python .\test\ack-lock\summarize.py --mechanisms .\test\target\ack-mechanisms --cluster .\test\target\ack-cluster --output .\test\target\ack-summary
```

上述命令使用新的输出目录。需要复测时，可为 `--output` 选择一个尚未存在的目录名。

反向测试依赖已编译的 JUnit 测试类，请先运行 `mvn -pl ripple-common test`，再执行 `.\test\ack-lock\verify_mutation.ps1`。原有 Maven 测试仍位于 `ripple-common/src/test/java`，由 Maven 正常发现。

## 3. 共享线程池测试

### 消息转发基线

```powershell
.\test\shared-thread-pool\run.ps1
```

默认对 1、10、30、50、100、200 个转发目标各测三轮，每轮有 5 条预热消息和 100 条正式消息，配置值为 1 KiB。开启 JFR 和关闭 JFR 分别运行。每个接收端使用独立的本机 TCP 端口，校验消息 UUID 和内容。发送端调用实际的转发处理器，接收端负责解码和校验，测量范围为目标列表已缓存且连接已建立的转发路径。

少量验证可运行 `.\test\shared-thread-pool\run.ps1 -Repeat 1 -Targets 1,10`。脚本会将本轮 `formal.csv`、`plain.csv`、`summary.csv` 与 JFR 记录放在独立的 `test/target/forward-*` 目录。

### 消息转发方案对照

```powershell
.\test\shared-thread-pool\compare.ps1
```

默认使用基线实验的六档目标数和每档三轮负载。每轮启动一个新的 Java 进程，关闭 JFR，三种方案按轮次轮换执行顺序。同一轮预建连接并预填客户端列表，预热 5 条消息，随后连续提交 100 条配置值为 1 KiB 的更新。原方案调用项目中的 `dispatchMessage()` 缓存命中分支，两种共享方案从实验程序调用相同的 Ripple 发送方法。

共享方案预先启动 8 个工作线程，按目标发送次数限制待执行和正在执行的工作，总上限为 256。每目标提交一项任务，或按最多 16 个目标提交一项任务。名额用完后实验驱动线程等待工作线程归还名额。额度在任务完成调用 Netty 异步写入后归还，接收端另行核对所有端口和消息 UUID 的组合。这里测量的是 TCP 消息到达，实验不运行完整的接收方 Ripple 实例。首次建立连接、消息列表缓存未命中和真实网络故障需要另做集成验证。

`test/target/forward-compare-*` 保存环境信息、逐轮数据 `trials.csv` 和中位数 `summary.csv`。线程峰值是 JVM 的全部 Java 线程，新增线程数统计正式负载窗口，共享方案预启动的 8 个线程单独记录。内存列分别记录 Java 堆采样和 Windows 进程私有提交内存。CPU 时间是整个 JVM 在线程间累加的时间，到达耗时从开始提交正式负载算起，直到所有本机接收端确认收齐。

可以运行 `.\test\shared-thread-pool\compare.ps1 -Repeat 1 -Targets 17` 检查分批方案的尾段。

### 正式转发路径的集群对照

```powershell
python .\test\shared-thread-pool\compare_cluster.py --clients 8 24 25 --duration 20 --rate 1 --budget-gib 4 --output .\test\target\forward-cluster
```

真实服务器固定为 3 个。所有客户端订阅同一配置，服务端采用 hashing、3 个候选目标以及默认三组客户端分发。客户端对同一个配置只选 1 个候选订阅节点，避免随机分散到不同节点。每个实例使用独立 JVM，配置为 `-Xms32m -Xmx128m -XX:ActiveProcessorCount=2`。整个进程组共享 4 GiB Windows 私有提交内存预算。正式发布默认每秒约 1 条、配置值 1,024 字节，持续 20 秒。通过条件包括确实进入客户端转发处理器、所有消息到达、至少 99.9% 的消息在 1 秒内到达处理器，以及最终配置值和持久化验证通过。JVM 可见核心数用于统一运行配置，CPU 百分比阈值由部署实验另行约定。

共享策略默认开启。每个客户端默认最多 8 个转发工作线程，可用 `-Dripple.forwarding.workers` 调整。`-Dripple.forwarding.capacity` 同时设置消息排队数和未完成目标发送数的上限，两者分别计数，默认各为 256。每条消息只提交一个任务，工作线程逐个申请目标发送名额。队列满时拒绝该条更新的转发并记日志，缓存命中时向服务器返回未接收。缓存未命中则先登记再请求列表，后续查询或转发失败会记录日志。现有应用协议未为这些失败实现端到端补投。

运行脚本时，两组使用相同的 JDBC、ACK、列表查询及连接逻辑。仅切换 `-Dripple.forwarding.legacy=true` 比较每批新建线程池和复用执行器。逐轮数据和各实例日志存于输出目录，切换档位时使用不同的本机进程和数据库。
