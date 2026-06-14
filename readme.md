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
<summary>待完成</summary>

3. 熔断
4. 降级
6. kafka
9. 用netty的零拷贝，如transferTo等方法
15. 使用户的extensions配置能够追加框架原有的
16. caffeine做缓存
17. 超时机制修复：当前超时只移除未处理请求，CompletableFuture未complete，调用方会永远阻塞在join()
18. 统一异常体系：定义RpcException/RpcTimeoutException/RpcServiceNotFoundException等，代理层还原服务端异常
19. Protobuf序列化与业务强耦合：convertObjectToProto硬编码HelloDto转换，需引入ConverterRegistry或改用Protostuff
20. Channel断线重连：Channel断开后无自动重连机制，心跳失败时直接CLOSE_ON_FAILURE
21. 重试机制：请求失败无重试，支持固定次数/指数退避重试
22. 本地服务缓存：每次RPC调用都查注册中心，需本地缓存+监听增量更新
23. 熔断降级：客户端无保护，持续向故障服务端发请求，需Circuit Breaker模式
24. 限流：服务端无限流保护，支持注解级别限流配置
25. 认证鉴权：无任何身份验证，需Token/AK-SK认证+TLS加密
26. 异步调用：当前future.join()阻塞等待，浪费Netty异步优势，支持CompletableFuture异步返回
27. Method缓存：RpcRequestHandler每次请求都getMethod反射查找，需缓存Method对象
28. Metrics监控：引入Micrometer采集调用量/成功率/P99延迟等指标
29. 链路追踪：集成OpenTelemetry，在RpcRequest中传播traceId/spanId
30. ServiceProvider合并：NacosServiceProvider与ZkServiceProvider逻辑重复，抽取AbstractServiceProvider基类
31. 配置中心统一：LoadRpcFrameworkYamlConfig.loadFromYaml()到处重复调用，统一为RpcConfiguration单例
32. called-api解耦：called-api不应依赖rpc-framework，将注解提取到rpc-annotations子模块
33. 依赖版本：Guava重复声明、Netty/Hessian/Kafka版本过旧有安全风险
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