package lilac.rpcframework.consensus.paxos;

import lilac.rpcframework.consensus.*;
import lilac.rpcframework.consensus.paxos.dto.*;
import lilac.rpcframework.consensus.statemachine.ConsensusStateMachine;
import lilac.rpcframework.consensus.store.ConsensusLogStore;
import lilac.rpcframework.consensus.transport.ConsensusMessageHandler;
import lilac.rpcframework.consensus.transport.ConsensusTransport;
import lilac.rpcframework.extension.ExtensionLoader;
import lombok.extern.slf4j.Slf4j;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Paxos 共识协议的 ConsensusProtocol 实现
 * 组装 PaxosProposer、PaxosAcceptor、PaxosLearner、MultiPaxosOptimizer
 * 通过 SPI 机制加载，配置 consensus.protocol=paxos 即可使用
 */
@Slf4j
public class PaxosConsensusProtocol implements ConsensusProtocol {

    private ConsensusConfig config;
    private PaxosProposer proposer;
    private PaxosAcceptor acceptor;
    private PaxosLearner learner;
    private MultiPaxosOptimizer multiPaxosOptimizer;
    private ConsensusTransport transport;
    private ConsensusStateMachine stateMachine;

    /** 实例ID计数器（对应日志索引） */
    private final AtomicLong instanceIdCounter = new AtomicLong(0);

    /** 待提交的命令 Future 映射 */
    private final ConcurrentMap<String, CompletableFuture<ConsensusResult>> pendingSubmits = new ConcurrentHashMap<>();

    /** 当前 Leader ID（Multi-Paxos 优化用） */
    private volatile String currentLeaderId = null;
    private int clusterSize = 1;

    private volatile boolean initialized = false;

    @Override
    public void init(ConsensusConfig config) {
        this.config = config;

        // 通过 SPI 加载各组件
        this.transport = Objects.requireNonNull(
                ExtensionLoader.getExtensionLoader(ConsensusTransport.class))
                .getExtension(config.getTransportType());

        this.stateMachine = Objects.requireNonNull(
                ExtensionLoader.getExtensionLoader(ConsensusStateMachine.class))
                .getExtension("service-registry");

        // 初始化 Paxos 三个角色
        clusterSize = parseClusterSize(config.getClusterMembers());
        this.proposer = new PaxosProposer(config.getSelfId(), transport, clusterSize);
        this.acceptor = new PaxosAcceptor(config.getSelfId());
        this.learner = new PaxosLearner(config.getSelfId(), stateMachine);

        // 初始化 Multi-Paxos 优化器
        this.multiPaxosOptimizer = new MultiPaxosOptimizer(config.getSelfId(), transport, clusterSize);

        // 创建传输层消息处理器
        ConsensusMessageHandler handler = this::handleConsensusMessage;

        // 启动传输层
        transport.start(config, handler);

        // 注册提交监听器
        learner.addCommitListener(this::onEntryCommitted);

        if (clusterSize == 1) {
            currentLeaderId = config.getSelfId();
        }

        initialized = true;
        log.info("PaxosConsensusProtocol initialized, nodeId={}, cluster={}",
                config.getSelfId(), config.getClusterMembers());
    }

    @Override
    public void shutdown() {
        if (transport != null) {
            transport.shutdown();
        }
        initialized = false;
        log.info("PaxosConsensusProtocol shutdown");
    }

    @Override
    public CompletableFuture<ConsensusResult> submit(byte[] command) {
        if (!initialized) {
            return CompletableFuture.completedFuture(ConsensusResult.fail("Protocol not initialized"));
        }

        long instanceId = instanceIdCounter.incrementAndGet();
        CompletableFuture<ConsensusResult> future = new CompletableFuture<>();
        String key = generateSubmitKey(command);
        pendingSubmits.put(key, future);

        // 如果 Multi-Paxos 优化启用且当前是 Leader，尝试跳过 Phase 1
        if (multiPaxosOptimizer.canSkipPhase1()) {
            boolean accepted = multiPaxosOptimizer.directAccept(instanceId, command);
            if (accepted) {
                log.debug("Multi-Paxos: skipped Phase 1 for instance={}", instanceId);
            }
        }

        // 发起提案
        proposer.propose(instanceId, command)
                .thenAccept(success -> {
                    if (success) {
                        // 通知 Learner 学习
                        learner.learn(instanceId, 0, command);

                        // 通知其他节点的 Learner
                        multiPaxosOptimizer.notifyLearners(instanceId, 0, command);

                        log.info("Paxos proposal chosen for instance={}", instanceId);
                    } else {
                        pendingSubmits.remove(key);
                        future.complete(ConsensusResult.fail("Proposal not chosen"));
                    }
                })
                .exceptionally(ex -> {
                    pendingSubmits.remove(key);
                    future.complete(ConsensusResult.fail(ex.getMessage()));
                    return null;
                });

        return future;
    }

    @Override
    public void addCommitListener(CommitListener listener) {
        if (learner != null) {
            learner.addCommitListener(listener);
        }
    }

    @Override
    public boolean isLeader() {
        return config != null && config.getSelfId().equals(currentLeaderId)
                || (multiPaxosOptimizer != null && multiPaxosOptimizer.isLeaderConfirmed());
    }

    @Override
    public String getLeaderId() {
        return currentLeaderId;
    }

    @Override
    public String getCurrentNodeId() {
        return config != null ? config.getSelfId() : null;
    }

    @Override
    public ClusterMetadata getClusterMetadata() {
        if (config == null) return null;

        ClusterMetadata metadata = ClusterMetadata.builder()
                .leaderId(currentLeaderId)
                .selfId(config.getSelfId())
                .build();

        if (config.getClusterMembers() != null) {
            String[] members = config.getClusterMembers().split(",");
            java.util.List<ClusterMetadata.NodeInfo> nodeInfos = new java.util.ArrayList<>();
            for (String member : members) {
                String[] parts = member.trim().split(":");
                if (parts.length >= 3) {
                    nodeInfos.add(ClusterMetadata.NodeInfo.builder()
                            .nodeId(parts[0])
                            .host(parts[1])
                            .consensusPort(Integer.parseInt(parts[2]))
                            .rpcPort(parts.length >= 4 ? Integer.parseInt(parts[3]) : config.getRpcPort())
                            .alive(true)
                            .build());
                }
            }
            metadata.setMembers(nodeInfos);
        }

        return metadata;
    }

    // ---- 内部方法 ----

    /**
     * 处理共识消息
     * 传输层收到消息后调用此方法进行路由
     */
    private Object handleConsensusMessage(Object message) {
        if (message instanceof PrepareRequest request) {
            return acceptor.handlePrepare(request);
        } else if (message instanceof AcceptRequest request) {
            return acceptor.handleAccept(request);
        } else if (message instanceof LearnRequest request) {
            learner.handleLearn(request);
            return LearnResponse.builder()
                    .instanceId(request.getInstanceId())
                    .success(true)
                    .learnerId(config.getSelfId())
                    .build();
        }
        log.warn("Unknown consensus message type: {}", message.getClass().getName());
        return null;
    }

    /**
     * 当日志条目被提交时的回调
     */
    private void onEntryCommitted(LogEntry entry) {
        if (entry.getData() != null) {
            String key = generateSubmitKey(entry.getData());
            CompletableFuture<ConsensusResult> future = pendingSubmits.remove(key);
            if (future != null) {
                future.complete(ConsensusResult.success(entry.getIndex(), entry.getTerm()));
            }
        }
    }

    private String generateSubmitKey(byte[] command) {
        return Integer.toHexString(java.util.Arrays.hashCode(command));
    }

    private int parseClusterSize(String clusterMembers) {
        if (clusterMembers == null || clusterMembers.isEmpty()) return 1;
        return clusterMembers.split(",").length;
    }
}
