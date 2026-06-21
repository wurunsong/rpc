package lilac.rpcframework.consensus.raft;

import lilac.rpcframework.consensus.ConsensusConfig;
import lilac.rpcframework.consensus.CommitListener;
import lilac.rpcframework.consensus.LogEntry;
import lilac.rpcframework.consensus.statemachine.ConsensusStateMachine;
import lilac.rpcframework.consensus.store.ConsensusLogStore;
import lilac.rpcframework.consensus.transport.ConsensusTransport;
import lilac.rpcframework.consensus.raft.dto.*;
import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Raft 节点核心
 * 管理节点的完整生命周期：状态转换、日志管理、消息处理
 */
@Slf4j
public class RaftNode {

    private final String nodeId;
    private final ConsensusConfig config;
    private final ConsensusLogStore logStore;
    private final ConsensusTransport transport;
    private final ConsensusStateMachine stateMachine;
    private final RaftElection election;
    private final RaftReplicator replicator;
    private final int clusterSize;

    /** 已提交的监听器列表 */
    private final List<CommitListener> commitListeners = new CopyOnWriteArrayList<>();

    /** 最后应用到状态机的日志索引 */
    private volatile long lastApplied = 0;

    public RaftNode(ConsensusConfig config, ConsensusLogStore logStore,
                    ConsensusTransport transport, ConsensusStateMachine stateMachine) {
        this.config = config;
        this.nodeId = config.getSelfId();
        this.logStore = logStore;
        this.transport = transport;
        this.stateMachine = stateMachine;

        // 初始化选举管理器
        this.clusterSize = parseClusterSize(config.getClusterMembers());
        this.election = new RaftElection(nodeId, transport, logStore, clusterSize, config.getElectionTimeoutMs());

        // 初始化日志复制器
        this.replicator = new RaftReplicator(nodeId, clusterSize, logStore, transport, election, this::applyCommittedEntries);

        // 设置选举回调
        election.setOnElectionTimeout(this::onElectionTimeout);
        election.setOnBecomeLeader(this::onBecomeLeader);
    }

    /**
     * 启动 Raft 节点
     */
    public void start() {
        election.start();
        if (clusterSize == 1) {
            election.startElection();
        }
        log.info("RaftNode started, nodeId={}", nodeId);
    }

    /**
     * 停止 Raft 节点
     */
    public void stop() {
        election.stop();
        replicator.stop();
        log.info("RaftNode stopped, nodeId={}", nodeId);
    }

    /**
     * 提交命令到 Raft 集群
     * 只有 Leader 才能接受客户端提交
     */
    public boolean submitCommand(byte[] command) {
        if (!isLeader()) {
            log.warn("Non-leader node={} cannot accept submit, leader={}", nodeId, election.getLeaderId());
            return false;
        }

        // 创建新的日志条目
        long nextIndex = logStore.getLastIndex() + 1;
        LogEntry entry = LogEntry.builder()
                .index(nextIndex)
                .term(election.getCurrentTerm())
                .type(LogEntry.EntryType.COMMAND)
                .data(command)
                .build();

        // 追加到本地日志
        logStore.append(entry);

        if (clusterSize == 1) {
            logStore.setCommitIndex(nextIndex);
            applyCommittedEntries();
        } else {
            // 通知复制器立即复制
            replicator.replicate();
        }

        log.debug("Leader appended entry at index={}, term={}", nextIndex, election.getCurrentTerm());
        return true;
    }

    // ---- 消息处理 ----

    /**
     * 处理 RequestVote 请求
     */
    public RequestVoteResponse handleRequestVote(RequestVoteRequest request) {
        return election.handleRequestVote(request);
    }

    /**
     * 处理 AppendEntries 请求
     */
    public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
        // 如果请求的任期更高，回退为 Follower
        if (request.getTerm() > election.getCurrentTerm()) {
            election.becomeFollower(request.getTerm());
        }

        // 如果任期比自己小，拒绝
        if (request.getTerm() < election.getCurrentTerm()) {
            return AppendEntriesResponse.builder()
                    .term(election.getCurrentTerm())
                    .success(false)
                    .build();
        }

        // 收到 Leader 的心跳/日志复制，重置选举超时
        election.resetElectionTimer();
        election.setLeaderId(request.getLeaderId());

        // 检查 prevLogIndex 处的日志是否匹配
        if (request.getPrevLogIndex() > 0) {
            LogEntry prevEntry = logStore.get(request.getPrevLogIndex());
            if (prevEntry == null || prevEntry.getTerm() != request.getPrevLogTerm()) {
                log.debug("Log mismatch at prevLogIndex={}, expected term={}, found={}",
                        request.getPrevLogIndex(), request.getPrevLogTerm(),
                        prevEntry != null ? prevEntry.getTerm() : "null");
                return AppendEntriesResponse.builder()
                        .term(election.getCurrentTerm())
                        .success(false)
                        .matchIndex(logStore.getLastIndex())
                        .build();
            }
        }

        // 追加新日志条目
        if (request.getEntries() != null && request.getEntries().length > 0) {
            for (byte[] entryData : request.getEntries()) {
                long newIndex = logStore.getLastIndex() + 1;
                LogEntry entry = LogEntry.builder()
                        .index(newIndex)
                        .term(request.getTerm())
                        .type(LogEntry.EntryType.COMMAND)
                        .data(entryData)
                        .build();
                logStore.append(entry);
            }
        }

        // 推进 commitIndex
        if (request.getLeaderCommit() > logStore.getCommitIndex()) {
            long newCommitIndex = Math.min(request.getLeaderCommit(), logStore.getLastIndex());
            logStore.setCommitIndex(newCommitIndex);
            applyCommittedEntries();
        }

        return AppendEntriesResponse.builder()
                .term(election.getCurrentTerm())
                .success(true)
                .matchIndex(logStore.getLastIndex())
                .build();
    }

    /**
     * 应用已提交但未应用的日志条目到状态机
     */
    private void applyCommittedEntries() {
        long commitIndex = logStore.getCommitIndex();
        while (lastApplied < commitIndex) {
            lastApplied++;
            LogEntry entry = logStore.get(lastApplied);
            if (entry != null) {
                stateMachine.apply(entry);

                // 通知提交监听器
                for (CommitListener listener : commitListeners) {
                    try {
                        listener.onCommit(entry);
                    } catch (Exception e) {
                        log.error("CommitListener error: {}", e.getMessage());
                    }
                }
            }
        }
    }

    // ---- 回调 ----

    private void onElectionTimeout() {
        log.info("Node={} election timeout, starting election", nodeId);
        election.startElection();
    }

    private void onBecomeLeader() {
        log.info("Node={} became leader, initializing replicator", nodeId);
        replicator.initializeAsLeader(election.getCurrentTerm());
        replicator.startHeartbeat(config.getHeartbeatIntervalMs());
    }

    // ---- Getters ----

    public boolean isLeader() {
        return election.getState() == RaftState.LEADER;
    }

    public RaftState getState() {
        return election.getState();
    }

    public String getLeaderId() {
        return election.getLeaderId();
    }

    public String getNodeId() {
        return nodeId;
    }

    public long getCurrentTerm() {
        return election.getCurrentTerm();
    }

    public void addCommitListener(CommitListener listener) {
        commitListeners.add(listener);
    }

    /**
     * 解析集群节点数
     */
    private int parseClusterSize(String clusterMembers) {
        if (clusterMembers == null || clusterMembers.isEmpty()) {
            return 1;
        }
        return clusterMembers.split(",").length;
    }
}
