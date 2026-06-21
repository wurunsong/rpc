package lilac.rpcframework.consensus.raft;

import lilac.rpcframework.consensus.*;
import lilac.rpcframework.consensus.dto.SubmitCommandRequest;
import lilac.rpcframework.consensus.dto.SubmitCommandResponse;
import lilac.rpcframework.consensus.statemachine.ConsensusStateMachine;
import lilac.rpcframework.consensus.store.ConsensusLogStore;
import lilac.rpcframework.consensus.transport.ConsensusMessageHandler;
import lilac.rpcframework.consensus.transport.ConsensusTransport;
import lilac.rpcframework.consensus.raft.dto.*;
import lilac.rpcframework.extension.ExtensionLoader;
import lombok.extern.slf4j.Slf4j;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Raft 共识协议的 ConsensusProtocol 实现
 * 组装 RaftNode、RaftElection、RaftReplicator 等组件
 * 通过 SPI 机制加载，配置 consensus.protocol=raft 即可使用
 */
@Slf4j
public class RaftConsensusProtocol implements ConsensusProtocol {

    private RaftNode raftNode;
    private ConsensusConfig config;
    private ConsensusLogStore logStore;
    private ConsensusTransport transport;
    private ConsensusStateMachine stateMachine;

    /** 待提交的命令 Future 映射：command hashCode -> CompletableFuture */
    private final ConcurrentMap<String, CompletableFuture<ConsensusResult>> pendingSubmits = new ConcurrentHashMap<>();

    private volatile boolean initialized = false;

    @Override
    public void init(ConsensusConfig config) {
        this.config = config;

        // 通过 SPI 加载各组件
        this.logStore = Objects.requireNonNull(
                ExtensionLoader.getExtensionLoader(ConsensusLogStore.class))
                .getExtension(config.getLogStoreType());

        this.transport = Objects.requireNonNull(
                ExtensionLoader.getExtensionLoader(ConsensusTransport.class))
                .getExtension(config.getTransportType());

        this.stateMachine = Objects.requireNonNull(
                ExtensionLoader.getExtensionLoader(ConsensusStateMachine.class))
                .getExtension("service-registry");

        // 创建传输层消息处理器
        ConsensusMessageHandler handler = this::handleConsensusMessage;

        // 启动传输层
        this.transport.start(config, handler);

        // 创建并启动 Raft 节点
        this.raftNode = new RaftNode(config, logStore, transport, stateMachine);

        // 注册提交监听器，用于完成 pendingSubmits 中的 Future
        raftNode.addCommitListener(this::onEntryCommitted);

        raftNode.start();
        initialized = true;

        log.info("RaftConsensusProtocol initialized, nodeId={}, cluster={}",
                config.getSelfId(), config.getClusterMembers());
    }

    @Override
    public void shutdown() {
        if (raftNode != null) {
            raftNode.stop();
        }
        if (transport != null) {
            transport.shutdown();
        }
        initialized = false;
        log.info("RaftConsensusProtocol shutdown");
    }

    @Override
    public CompletableFuture<ConsensusResult> submit(byte[] command) {
        if (!initialized) {
            return CompletableFuture.completedFuture(ConsensusResult.fail("Protocol not initialized"));
        }

        if (!raftNode.isLeader()) {
            String leaderId = raftNode.getLeaderId();
            if (leaderId == null || leaderId.isEmpty()) {
                return CompletableFuture.completedFuture(ConsensusResult.fail("No leader elected"));
            }
            return transport.send(leaderId,
                            SubmitCommandRequest.builder().command(command).build(),
                            SubmitCommandResponse.class)
                    .thenApply(response -> response.isSuccess()
                            ? ConsensusResult.success(response.getIndex(), response.getTerm())
                            : ConsensusResult.fail(response.getErrorMessage()));
        }

        CompletableFuture<ConsensusResult> future = new CompletableFuture<>();
        String key = generateSubmitKey(command);
        pendingSubmits.put(key, future);

        boolean success = raftNode.submitCommand(command);
        if (!success) {
            pendingSubmits.remove(key);
            future.complete(ConsensusResult.fail("Failed to submit command"));
        }

        return future;
    }

    @Override
    public void addCommitListener(CommitListener listener) {
        if (raftNode != null) {
            raftNode.addCommitListener(listener);
        }
    }

    @Override
    public boolean isLeader() {
        return raftNode != null && raftNode.isLeader();
    }

    @Override
    public String getLeaderId() {
        return raftNode != null ? raftNode.getLeaderId() : null;
    }

    @Override
    public String getCurrentNodeId() {
        return config != null ? config.getSelfId() : null;
    }

    @Override
    public ClusterMetadata getClusterMetadata() {
        if (raftNode == null || config == null) {
            return null;
        }

        ClusterMetadata metadata = ClusterMetadata.builder()
                .leaderId(raftNode.getLeaderId())
                .selfId(config.getSelfId())
                .build();

        // 解析集群成员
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
        if (message instanceof RequestVoteRequest request) {
            return raftNode.handleRequestVote(request);
        } else if (message instanceof AppendEntriesRequest request) {
            return raftNode.handleAppendEntries(request);
        } else if (message instanceof SubmitCommandRequest request) {
            return handleSubmitCommand(request);
        }
        log.warn("Unknown consensus message type: {}", message.getClass().getName());
        return null;
    }

    private SubmitCommandResponse handleSubmitCommand(SubmitCommandRequest request) {
        try {
            ConsensusResult result = submit(request.getCommand()).join();
            return SubmitCommandResponse.builder()
                    .success(result.isSuccess())
                    .index(result.getIndex())
                    .term(result.getTerm())
                    .errorMessage(result.getErrorMessage())
                    .build();
        } catch (Exception e) {
            return SubmitCommandResponse.builder()
                    .success(false)
                    .errorMessage(e.getMessage())
                    .build();
        }
    }

    /**
     * 当日志条目被提交时的回调
     * 完成 pendingSubmits 中对应的 Future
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

    /**
     * 生成提交命令的映射 key
     */
    private String generateSubmitKey(byte[] command) {
        return Integer.toHexString(java.util.Arrays.hashCode(command));
    }
}
