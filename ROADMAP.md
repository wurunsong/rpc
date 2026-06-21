# Lilac RPC — 能力演进路线图

> 本文件只列**大能力模块**——能在简历上写一行、面试中讲出设计深度、体现分布式系统全局视野的东西。
>
> 不收录 bug 修复、代码重构、性能微调这类工程琐事（它们该进 commit message，不进路线图）。
> 每个能力都标注：**简历表述 / 面试讲点 / 设计要点 / 状态**。

---

## 状态图例

| 标记 | 含义 |
|------|------|
| ✅ | 已完成 |
| 🚧 | 进行中 |
| 📋 | 规划中 |

---

## 🎯 第一梯队 — 稳定性治理三件套（面试最高频）

这是中级 → 高级工程师的分水岭。单独成块讲，也能串成一个完整的"如何防止雪崩"故事。

### 1. 熔断降级 📋

- **简历表述**：实现客户端熔断器（Circuit Breaker），支持 Closed / Open / Half-Open 三态自动切换，配合可配置的降级回退策略，防止下游服务故障引发级联雪崩。
- **面试讲点**：三态状态机设计、滑动窗口统计失败率、Half-Open 探测恢复、熔断与重试的协作、降级 fallback 的优雅实现。
- **设计要点**：
  - 在 Cluster Invoker 层包裹调用，所有出站请求先过熔断器
  - 滑动窗口（非固定窗口）统计单位时间内失败率 / 慢调用比例
  - `@RpcReference(fallback = "...")` 注解式声明降级方法
  - 三态参数（失败率阈值、open 持续时间、half-open 探测请求数）全部 YAML 可配

### 2. 限流 📋

- **简历表述**：实现服务端注解级限流 `@RateLimit`，支持令牌桶与滑动窗口两种算法，SPI 可扩展，保护单实例不被突发流量压垮。
- **面试讲点**：令牌桶 vs 滑动窗口 vs 漏桶的取舍、单机限流的并发安全实现、为什么不在框架层做分布式限流（依赖 Redis 会破坏无外部依赖的特性）。
- **设计要点**：
  - 服务端在反射调用前拦截，AOP 式切入
  - 令牌桶：`RateLimiter` 思路，支持突发流量
  - 滑动窗口：精确但内存开销大
  - 限流维度：方法级 / 服务级 / 全局，按粒度优先级取最严格的
  - 限流后返回标准错误码，客户端可据此触发熔断

### 3. 重试 + 超时 + 熔断的协同 📋

- **简历表述**：构建"超时控制 → 指数退避重试 → 熔断保护"的完整稳定性链路，三者参数协同避免重试风暴放大故障。
- **面试讲点**：超时预算（timeout budget）如何在上游/下游间分配、重试退避为什么不能固定间隔（惊群效应）、重试次数 × 超时时间必须小于上游超时的约束。
- **设计要点**：
  - 每跳 RPC 有独立超时，全链路有超时预算
  - 指数退避 + 抖动（jitter）避免重试同步化
  - 重试请求要剔除已失败节点（结合负载均衡的状态）
  - 熔断 Open 时不重试（短路）

---

## 🔭 第二梯队 — 可观测性（体现"我会让系统可运维")

做完一个 RPC 框架如果"出了问题不知道哪儿出问题"，说明还停留在 demo 阶段。可观测性是生产级系统的入场券。

### 4. 分布式链路追踪 📋

- **简历表述**：实现 traceId / spanId 跨进程透传，集成 OpenTelemetry，支持跨多级 RPC 调用还原完整调用链。
- **面试讲点**：Trace Context 如何在 RPC 协议头中传播（W3C Trace Context）、span 的父子关系如何在异步（虚拟线程）下保持、采样策略为什么必要。
- **设计要点**：
  - 在协议头新增 trace 字段（或复用现有扩展位）
  - 客户端 inject context，服务端 extract 并续接 span
  - MDC 集成，日志自动带上 traceId
  - 虚拟线程场景下的 ThreadLocal 上下文传递（`ScopedValue` 或手工 propagate）

### 5. Metrics 指标采集 📋

- **简历表述**：基于 Micrometer 采集 QPS / 成功率 / P99 延迟 / 熔断状态等核心指标，暴露 Prometheus 端点。
- **面试讲点**：为什么用直方图而非平均值（长尾问题）、P99 vs TP99、Counter / Gauge / Timer / Histogram 四种指标类型如何选用。
- **设计要点**：
  - 客户端：调用延迟、失败率、熔断状态、重试次数
  - 服务端：QPS、处理耗时、限流拒绝数、虚拟线程活跃数
  - 分位桶（histogram bucket）配置覆盖 P50/P90/P99/P999

---

## 🏗️ 第三梯队 — 高级特性（区分度拉满）

这些是 Dubbo/gRPC 用户都听过、但自己实现过的人很少的能力。每做一个都是简历上的一行亮点。

### 6. 优雅上下线 📋

- **简历表述**：实现服务提供方优雅上下线流程——上线时先注册再预热逐步接流量，下线时先摘流量再等待在途请求完成最后关闭，保证发布期间零请求失败。
- **面试讲点**：为什么注册成功不等于能接流量（JIT 预热、连接池、缓存）、下线时的 in-flight 请求如何 Drain、与 Spring 生命周期如何衔接。
- **设计要点**：
  - 上线：注册后进入 warmup 阶段，客户端按权重渐进放量
  - 下线：`@PreDestroy` → 主动注销注册中心 → 拒绝新请求 → 等待在途请求（带超时）→ 关闭 Netty
  - 配合客户端重试实现无感发布

### 7. 泛化调用 📋

- **简历表述**：支持泛化调用，调用方无需依赖服务接口 jar，通过 `GenericService` 传入方法名 + 参数类型 + 参数值即可发起 RPC。
- **面试讲点**：网关场景为什么必须泛化调用、如何处理参数类型解析、为什么这破坏了类型安全但必要。
- **设计要点**：
  - `GenericService.$invoke(method, paramTypes, paramArgs)`
  - 协议层标记泛化请求，服务端按字符串类名反射加载
  - 典型应用：API 网关、服务治理控制台

### 8. 服务分组与版本路由 📋

- **简历表述**：支持 `@RpcService(group, version)` 多版本灰度发布，客户端按 group/version 精确路由，实现灰度发布与 A/B 测试。
- **面试讲点**：注册中心数据模型如何设计（service:group:version 三级）、灰度路由规则如何动态下发、与负载均衡的关系。
- **设计要点**：
  - 服务注册名编码 group/version（当前已部分支持，需完善路由逻辑）
  - 客户端订阅时按 group/version 过滤
  - 规则路由：按权重 / 按 header / 按 hash 灯

### 9. 异步调用 `CompletableFuture<R>` 📋

- **简历表述**：支持服务方法返回 `CompletableFuture<R>`，客户端非阻塞获取结果，充分发挥 Netty 异步 IO 优势。
- **面试讲点**：为什么不直接 future.get()（丢失了异步语义）、异步链如何编排、与虚拟线程的关系（异步 vs 大量轻量线程的权衡）。
- **设计要点**：
  - 代理层识别返回类型为 CompletableFuture 时，不 join，直接返回内部 future
  - 服务端方法支持返回 CompletableFuture（需要 CompletableFuture-aware 的 invoke）

### 10. 零拷贝优化 📋

- **简历表述**：基于 Netty 的多层零拷贝机制优化 RPC 协议编解码与传输路径——应用层用 `CompositeByteBuf` 合并协议头与消息体避免内存拷贝，操作系统层用 `FileRegion` / `transferTo` 实现内核态直传。
- **面试讲点**：这是体现"我懂 Netty 底层"的硬核题。要讲清楚零拷贝的**三个层次**（很多人只知道 mmap/sendfile，答不全）：
  1. **OS 层零拷贝**：`mmap` 把内核缓冲区映射到用户空间省一次 CPU 拷贝；`sendfile` 直接在内核态 DMA→socket，整条链路零 CPU 拷贝。Netty 用 `FileRegion`（封装 `FileChannel.transferTo`）实现。
  2. **Netty 层 ByteBuf 零拷贝**：`CompositeByteBuf` 把多个 ByteBuf 逻辑合并成 一个、免去 `System.arraycopy`；`Unpooled.wrappedBuffer` / `slice` / `duplicate` 都是同一类思路。这是**应用代码最常用**的一层。
  3. **Netty 的池化 + 直接内存**：`PooledByteBufAllocator` + 堆外 `DirectByteBuf`，减少 GC 压力并避免堆→堆外的一次拷贝（write 时）。
- **设计要点**（结合本项目现状）：
  - **现状痛点**：当前 `RpcMessageEncoder` 把 magic / version / 各字段逐个 `writeByte`/`writeInt` 写入同一个 ByteBuf（`RpcMessageEncoder.java:43-51`），属于多次内存写入。虽不致命，但可优化。
  - **优化方向一（CompositeByteBuf）**：协议头单独构造一个小的 ByteBuf，消息体是 serialize/compress 产出的 `byte[]`（已存在），用 `CompositeByteBuf` 逻辑拼接两者再写出，避免 body 被整体 copy 一次到外层 buffer。
  - **优化方向二（大 body 场景的 FileRegion）**：如果未来支持大文件/大消息传输，用 `FileRegion` 走 `transferTo`，省去文件→用户态→socket 的两次拷贝。
  - **优化方向三（堆外内存）**：评估编解码用 `DirectByteBuf` 是否收益大于分配开销（小消息反而可能更慢，需 benchmark）。
- **⚠️ 工程提醒**：零拷贝优化**必须 benchmark 验证**，小消息场景下 CompositeByteBuf 的合并开销可能抵消省下的 copy。讲的时候要主动提"我测过、什么场景有收益"，避免被追问"你测了吗"翻车。

---

## ✅ 已完成补强 — 共识注册中心接入 RPC 主链路

### 11. Consensus 注册中心 ✅

- **简历表述**：将自研 Raft / Multi-Paxos 共识模块接入 RPC 框架注册发现主链路，实现 `registry.type=consensus` 时服务发布、服务发现、Leader 写入转发和状态机查询均由共识协议驱动，无需依赖 ZK / Nacos。
- **面试讲点**：为什么必须共享同一个 `ConsensusProtocol` 与 `ServiceRegistryStateMachine` 实例；服务注册命令如何从 `@RpcService` 发布进入共识日志；Leader / Follower 写请求如何处理；`commitIndex` 推进后如何应用状态机；为什么仍要诚实区分"可运行接入"与"生产级共识系统"。
- **设计要点**：
  - 新增 `ConsensusBootstrap` 作为 RPC 框架内的共识生命周期入口，统一持有 `ConsensusProtocol`、`ServiceRegistryStateMachine`、`LoadBalance`、`ConsensusClusterManager`
  - `ConsensusServiceProvider.publishService()` 发布本地服务后，调用 `ConsensusServiceRegistry.register()` 提交注册命令
  - `ConsensusServiceRegistry.lookupService()` 直接查询 `ServiceRegistryStateMachine`，再复用现有负载均衡选择地址
  - `NettyConsensusTransport` 由本地模拟升级为真实 Netty request / response 通道，节点按 `nodeId -> consensusPort` 建连，使用 requestId 匹配响应
  - Raft 单节点可立即选主并提交；多节点 Leader 推进 `commitIndex` 后应用状态机；Follower 写请求通过 `SubmitCommandRequest` 转发给 Leader
  - YAML loader 改为 classpath 优先，避免测试/模块运行时因路径差异加载不到 `lilac-rpc.yaml`

---

## 🎓 共识模块的定位说明（重要）

> 当前 Raft / Multi-Paxos 已经**接入 RPC 注册发现主链路**：`registry.type=consensus` 时，服务注册会提交到共识日志，提交后应用到 `ServiceRegistryStateMachine`，客户端服务发现从该状态机读取地址；`NettyConsensusTransport` 已具备真实跨节点 request / response 通道。
>
> **简历建议表述**："自研 Raft / Multi-Paxos 共识模块，并将其接入 RPC 注册中心，实现基于共识日志复制的服务注册发现。"
>
> **不建议表述**："实现了生产级 Raft/Paxos 注册中心。"

当前仍需保留边界：日志存储默认是内存实现，缺少生产级持久化、快照安装、成员变更、故障恢复与完整压测；Paxos 当前更偏算法演示，Raft 是主推荐路径。后续如果要继续拔高，可以把 `ConsensusLogStore` 从 memory 扩展为 file / RocksDB，并补多节点故障恢复测试。

---

## 优先级建议

| 阶段 | 推荐顺序 | 理由 |
|------|----------|------|
| **第一步** | 熔断 → 重试/超时协同 → 限流 | 稳定性三件套是面试最高频，且三者天然串联，讲一个完整故事 |
| **第二步** | 链路追踪 → Metrics | 可观测性让项目从"能跑"变成"能运维"，是生产级入场券 |
| **第三步** | 共识持久化/故障恢复 → 优雅上下线 → 异步调用 → 零拷贝 → 泛化/分组 | 共识已接入主链路，继续补持久化和恢复能把"自研注册中心"讲得更完整 |

---

## 不收录原则（提醒自己）

以下内容**不进路线图**，只在实现时默默修掉：
- 单个 bug 修复（超时未 complete、响应 null 关闭客户端…）
- 代码重构（合并重复类、抽取基类、统一配置入口…）
- 性能微优化（Method 缓存、对象池…）
- 依赖升级、注释修正、命名调整

**判断标准**：如果一个改动，面试官不会主动追问"你是怎么设计的"，那它就不配叫"能力"，不进路线图。
