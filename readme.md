# **Lilac RPC — 面向学习与面试的轻量级分布式RPC框架**

## 架构概览

```
┌─────────────┐     ┌──────────────────────────────────────────────┐     ┌─────────────┐
│  rpc-client  │────▶│              rpc-framework                   │◀────│  rpc-server  │
│  (调用方)    │     │  ┌─────────┐ ┌──────────┐ ┌─────────────┐ │     │  (提供方)    │
│  JDK/CGLIB  │     │  │ 代理层  │ │ 传输层   │ │ 共识层      │ │     │  @RpcService │
│  代理       │     │  │ Proxy   │ │ Netty    │ │ Raft/Paxos  │ │     │  注册服务    │
│             │     │  └─────────┘ └──────────┘ └─────────────┘ │     │             │
│  @RpcReference│    │  ┌─────────┐ ┌──────────┐ ┌─────────────┐ │     │  虚拟线程    │
│  自动注入    │     │  │ 注册层  │ │ 序列化   │ │ 负载均衡    │ │     │  执行方法    │
│             │     │  │ZK/Nacos │ │Proto/Hess│ │4种策略      │ │     │             │
│             │     │  │Consensus│ │          │ │             │ │     │             │
└─────────────┘     │  └─────────┘ └──────────┘ └─────────────┘ │     └─────────────┘
                    └──────────────────────────────────────────────┘
```

## 模块说明

| 模块 | 职责 |
|------|------|
| `rpc-framework` | 框架核心：代理、传输、序列化、注册、负载均衡、共识、虚拟线程 |
| `called-api` | 服务契约：定义客户端与服务端共享的接口和DTO |
| `rpc-server` | 服务端：实现业务接口，通过 `@RpcService` 暴露服务 |
| `rpc-client` | 客户端：通过 `@RpcReference` 自动代理注入，透明调用远程方法 |

## 快速开始

### 环境要求
- **JDK 24+**（虚拟线程需要 JDK 21+，推荐 24+ 以彻底避免 synchronized pinning）
- **ZooKeeper** 或 **Nacos** 作为注册中心

### 启动步骤
1. 在 `lilac-rpc.yaml` 中配置注册中心地址、序列化方式、负载均衡策略等；
2. 启动 `RpcServerApplication`（服务端）；
3. 启动 `RpcClientApplication`（客户端）；
4. 控制台会打印 RPC 调用结果。

---

## 核心特性

### 1. Spring Boot 深度集成
- 服务端自动启动 `RpcServerAutoStarter`，`@PreDestroy` 钩子自动清除注册中心节点；
- 客户端 `SpringBeanPostProcessor` 自动将 `@RpcReference` 标注的接口替换为 RPC 代理 Bean；
- `@RpcService` / `@RpcReference` 支持自定义服务注册名。

### 2. 多序列化方式
- **Protobuf**（默认）：高性能二进制序列化
- **Hessian**：跨语言兼容序列化

### 3. 多负载均衡策略
| 策略 | 配置值 | 说明 |
|------|--------|------|
| 轮询 | `rr` | Round Robin |
| 随机 | `random` | Random |
| IP哈希 | `ih` | IP Hash |
| 最小连接数 | `lc` | Least Connections (pick-2) |
| 最小时延 | `ld` | Least Delay (pick-2) |

### 4. 多注册中心支持
- **ZooKeeper**：基于 Curator 实现，自动创建临时节点
- **Nacos**：支持命名空间隔离、用户认证
- **Consensus**：基于 Raft/Paxos 共识的自注册中心，无需外部依赖

### 5. 多代理方式
- **JDK 动态代理**：接口类型
- **CGLIB 代理**：类类型

### 6. SPI 可扩展机制
- 所有核心组件均通过 `@SPI` 标注，支持运行时动态替换；
- 用户可在 `resources/extensions/` 中追加配置，与框架默认配置合并；
- 使用统一 ClassLoader 加载，client/server 模块均可扩展。

---

## 分布式共识架构

框架内置了 **Raft** 和 **Paxos** 两种分布式共识算法，通过 SPI + YAML 配置一键切换，无需修改代码。

### 设计原则
- **依赖倒置**：上层模块依赖 `ConsensusProtocol` SPI 接口，不依赖 Raft/Paxos 具体实现；
- **开闭原则**：新增共识协议只需实现 SPI 接口并配置，无需修改现有代码；
- **单一职责**：共识协议、日志存储、网络传输、状态机各自独立 SPI 接口。

### 架构分层
```
ConsensusProtocol (SPI顶层接口)
├── RaftConsensusProtocol
│   ├── RaftNode          — Follower/Candidate/Leader 三态切换
│   ├── RaftElection      — 选举超时驱动、RequestVote 投票
│   └── RaftReplicator    — 日志复制、心跳、commitIndex 推进
└── PaxosConsensusProtocol
    ├── PaxosProposer     — Prepare + Accept 两阶段提交
    ├── PaxosAcceptor     — 承诺 + 接受逻辑
    ├── PaxosLearner      — 学习已选定值，应用到状态机
    └── MultiPaxosOptimizer — 稳定 Leader 跳过 Phase1 优化

支撑组件（均为 @SPI 接口）：
├── ConsensusLogStore       — 日志存储（内存/文件）
├── ConsensusTransport      — 网络传输（Netty）
└── ConsensusStateMachine   — 状态机（服务注册 / RPC请求日志）
```

### 集群模式
- `ClusterAwareStarter` 自动检测 YAML 配置，启动集群模式；
- Leader/Follower 路由：Follower 收到请求自动重定向到 Leader；
- `ConsensusServiceRegistry` 替代 ZK/Nacos，通过共识复制服务注册数据；
- `ServiceRegistryStateMachine` 状态机维护完整的服务注册表。

### 配置示例
```yaml
lilac-rpc:
  consensus:
    protocol: raft       # raft / paxos，切换共识算法
    cluster:
      self-id: node1
      members:
        - id: node1
          address: 127.0.0.1
          consensus-port: 10201
          rpc-port: 10180
        - id: node2
          address: 127.0.0.1
          consensus-port: 10202
          rpc-port: 10181
        - id: node3
          address: 127.0.0.1
          consensus-port: 10203
          rpc-port: 10182
    election-timeout-ms: 3000
    heartbeat-interval-ms: 500
    log-store: memory    # memory / file
    transport: netty     # netty
```

---

## 虚拟线程

框架支持 JDK 21+ 虚拟线程（Project Loom），在 `lilac-rpc.yaml` 中一键开启：

```yaml
lilac-rpc:
  virtual-thread:
    enabled: true       # 开启虚拟线程模式
```

### 工作原理
- **开启时**：客户端请求到达 Netty IO 线程后，业务方法调用被提交到虚拟线程执行器，IO 线程立即释放，支持海量并发连接；
- **关闭时**：业务方法在 `DefaultEventLoopGroup` 的平台线程池中同步执行（默认行为）。

### JDK 版本建议
| JDK 版本 | 虚拟线程支持 | synchronized pinning |
|----------|-------------|---------------------|
| JDK 21 | ✅ 正式发布 (JEP 444) | ⚠️ 存在 pinning 问题 |
| **JDK 24+** | ✅ | ✅ 彻底解决 (JEP 491) |

---

## YAML 配置参考

```yaml
lilac-rpc:
  registry:
    type: nacos                  # nacos / zk / consensus
    address: 127.0.0.1:8848
    max-retries: 3
    nacos:
      username: nacos
      password: nacos
      namespace: ""
  compress:
    type: gzip                  # gzip
    buffer-size: 4096
  codec:
    type: protobuf              # protobuf / hessian
  loadbalance:
    type: lc                    # rr / random / ih / lc / ld
  server-port: 10180
  max-idle-time: 1
  server-address: 127.0.0.1
  virtual-thread:
    enabled: false              # true: 虚拟线程模式, false: 平台线程模式
  # consensus:                 # 集群模式配置（见上方「分布式共识架构」）
```

---

## TODO List

<details>
<summary>已完成</summary>

1. ~~钩子没发挥作用~~ ✅
2. ~~client和server 与spring集成~~ ✅
5. ~~nacos~~ ✅
7. ~~负载均衡~~ ✅
10. ~~用cglib做代理~~ ✅
11. ~~用yaml配置，不用Constants配置~~ ✅
12. ~~加载yaml配置的时候，用的静态方法，先于spring，slf4j好像没法用~~ ✅
13. ~~protobuf序列化方式~~ ✅
14. ~~SPI机制是否真的可以在client/server模块下进行扩展~~ ✅
8. ~~集群（分布式共识架构 Raft/Paxos）~~ ✅
</details>

<details>
<summary>⭐ 第一梯队 — 面试高频 + 架构能力</summary>

34. 熔断降级：客户端 Circuit Breaker 模式（Closed/Open/Half-Open 三态），持续失败后快速拒绝，半开探测恢复，支持降级回退
35. 限流：服务端注解级限流 `@RateLimit(100)`，令牌桶/滑动窗口算法，SPI 可扩展限流策略
36. 重试机制：请求失败后指数退避重试，配合熔断使用避免雪崩，支持配置最大重试次数和退避策略
37. 超时机制修复：当前超时只移除未处理请求，CompletableFuture 未 complete，调用方永远阻塞在 join()，需加 ScheduledTimeout
38. 异步调用：支持 `CompletableFuture<R>` 异步返回，不浪费 Netty 异步优势
</details>

<details>
<summary>🔷 第二梯队 — 体现深度 + 区分度</summary>

39. 链路追踪：RpcRequest 传播 traceId/spanId，集成 OpenTelemetry，支持跨服务调用链还原
40. Metrics 监控：引入 Micrometer 采集 QPS/成功率/P99 延迟等指标，暴露 Prometheus 端点
41. 本地服务缓存：客户端缓存注册中心数据 + Watch 增量更新，减少注册中心压力
42. 统一异常体系：定义 RpcException/RpcTimeoutException/RpcServiceNotFoundException 等，代理层还原服务端异常栈
43. Channel 自动重连：断线后自动重建连接 + 请求重试队列，心跳失败时不直接关闭
</details>

<details>
<summary>🔹 第三梯队 — 工程成熟度</summary>

3. 熔断（合并至34）
4. 降级（合并至34）
6. kafka
9. 用netty的零拷贝，如transferTo等方法
15. 使用户的extensions配置能够追加框架原有的
16. caffeine做缓存
19. Protobuf序列化与业务强耦合：convertObjectToProto硬编码HelloDto转换，需引入ConverterRegistry或改用Protostuff
22. 本地服务缓存（合并至41）
23. 熔断降级（合并至34）
24. 限流（合并至35）
25. 认证鉴权：Token/AK-SK 认证 + TLS 加密传输
27. Method缓存：RpcRequestHandler每次请求都getMethod反射查找，需缓存Method对象
30. ServiceProvider合并：NacosServiceProvider与ZkServiceProvider逻辑重复，抽取AbstractServiceProvider基类
31. 配置中心统一：LoadRpcFrameworkYamlConfig.loadFromYaml()到处重复调用，统一为RpcConfiguration单例
32. called-api解耦：called-api不应依赖rpc-framework，将注解提取到rpc-annotations子模块
33. 依赖版本：Guava重复声明、Netty/Hessian/Kafka版本过旧有安全风险
44. 动态配置中心：运行时热更新 YAML 配置（超时、限流阈值等），无需重启
45. 泛化调用：无需接口jar包，通过 GenericService 传入方法名+参数类型+参数值即可调用
46. 服务分组 & 版本：`@RpcService(group="v2", version="1.1")` 灰度路由
47. Mock 机制：`@RpcReference(mock=true)` 自动返回模拟数据，方便联调
48. 优雅上下线：服务端注册→预热→接流量；下线→摘流量→等待在途请求完成→停止
</details>

---

## 技术栈

| 类别 | 技术 |
|------|------|
| 语言 | Java 24 |
| 框架 | Spring Boot 3.5 |
| 网络传输 | Netty 4.1 |
| 注册中心 | ZooKeeper (Curator) / Nacos |
| 序列化 | Protobuf / Hessian |
| 代理 | JDK Dynamic Proxy / CGLIB |
| 共识算法 | Raft / Multi-Paxos (自研) |
| 并发模型 | Virtual Thread (JDK 24, JEP 491) |
| 配置 | Jackson YAML |
| 扩展机制 | 自研 SPI (@SPI + ExtensionLoader) |