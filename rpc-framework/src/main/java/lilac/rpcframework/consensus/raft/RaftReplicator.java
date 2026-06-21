package lilac.rpcframework.consensus.raft;

import lilac.rpcframework.consensus.LogEntry;
import lilac.rpcframework.consensus.store.ConsensusLogStore;
import lilac.rpcframework.consensus.transport.ConsensusTransport;
import lilac.rpcframework.consensus.raft.dto.AppendEntriesRequest;
import lilac.rpcframework.consensus.raft.dto.AppendEntriesResponse;
import lombok.extern.slf4j.Slf4j;

import java.util.Map;
import java.util.concurrent.*;

/**
 * Raft 日志复制器
 * Leader 端使用，负责：
 * - 向 Followers 复制日志条目
 * - 发送心跳
 * - 推进 commitIndex
 */
@Slf4j
public class RaftReplicator {

    private final String leaderId;
    private final int clusterSize;
    private final ConsensusLogStore logStore;
    private final ConsensusTransport transport;
    private final RaftElection election;
    private final Runnable commitIndexAdvancedCallback;

    /** 每个 Follower 的 nextIndex：下一次要发送的日志索引 */
    private final Map<String, Long> nextIndexMap = new ConcurrentHashMap<>();

    /** 每个 Follower 的 matchIndex：已成功复制的最高日志索引 */
    private final Map<String, Long> matchIndexMap = new ConcurrentHashMap<>();

    /** 心跳定时器 */
    private ScheduledFuture<?> heartbeatTimer;

    /** 定时调度器 */
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "raft-replicator");
        t.setDaemon(true);
        return t;
    });

    private volatile long currentTerm = 0;

    public RaftReplicator(String leaderId, int clusterSize,
                          ConsensusLogStore logStore, ConsensusTransport transport,
                          RaftElection election, Runnable commitIndexAdvancedCallback) {
        this.leaderId = leaderId;
        this.clusterSize = clusterSize;
        this.logStore = logStore;
        this.transport = transport;
        this.election = election;
        this.commitIndexAdvancedCallback = commitIndexAdvancedCallback;
    }

    /**
     * 当节点成为 Leader 时初始化
     * 将所有 Follower 的 nextIndex 设为日志末尾 + 1
     */
    public void initializeAsLeader(long term) {
        this.currentTerm = term;
        long nextIdx = logStore.getLastIndex() + 1;

        for (int i = 0; i < clusterSize; i++) {
            String nodeId = "node" + (i + 1);
            if (!nodeId.equals(leaderId)) {
                nextIndexMap.put(nodeId, nextIdx);
                matchIndexMap.put(nodeId, 0L);
            }
        }
        log.info("Replicator initialized as leader, nextIndex={}", nextIdx);
    }

    /**
     * 启动心跳
     * Leader 定期发送空的 AppendEntries 作为心跳
     */
    public void startHeartbeat(long heartbeatIntervalMs) {
        stopHeartbeat();
        heartbeatTimer = scheduler.scheduleAtFixedRate(() -> {
            try {
                sendHeartbeat();
            } catch (Exception e) {
                log.error("Heartbeat error: {}", e.getMessage());
            }
        }, 0, heartbeatIntervalMs, TimeUnit.MILLISECONDS);
        log.info("Heartbeat started, interval={}ms", heartbeatIntervalMs);
    }

    /**
     * 停止心跳
     */
    public void stopHeartbeat() {
        if (heartbeatTimer != null) {
            heartbeatTimer.cancel(false);
        }
    }

    /**
     * 停止复制器
     */
    public void stop() {
        stopHeartbeat();
        scheduler.shutdown();
    }

    /**
     * 发送心跳（空的 AppendEntries）
     */
    private void sendHeartbeat() {
        for (String nodeId : nextIndexMap.keySet()) {
            sendAppendEntries(nodeId);
        }
    }

    /**
     * 触发日志复制
     * 在有新日志条目追加时调用
     */
    public void replicate() {
        for (String nodeId : nextIndexMap.keySet()) {
            sendAppendEntries(nodeId);
        }
    }

    /**
     * 向指定 Follower 发送 AppendEntries
     */
    private void sendAppendEntries(String targetNodeId) {
        Long nextIdx = nextIndexMap.get(targetNodeId);
        if (nextIdx == null) return;

        long prevLogIndex = nextIdx - 1;
        long prevLogTerm = 0;
        if (prevLogIndex > 0) {
            LogEntry prevEntry = logStore.get(prevLogIndex);
            prevLogTerm = prevEntry != null ? prevEntry.getTerm() : 0;
        }

        // 获取从 nextIdx 开始的所有日志条目
        long lastIndex = logStore.getLastIndex();
        byte[][] entries;
        if (nextIdx <= lastIndex) {
            java.util.List<LogEntry> entryList = logStore.getRange(nextIdx, lastIndex);
            entries = new byte[entryList.size()][];
            for (int i = 0; i < entryList.size(); i++) {
                entries[i] = entryList.get(i).getData();
            }
        } else {
            entries = new byte[0][]; // 心跳
        }

        AppendEntriesRequest request = AppendEntriesRequest.builder()
                .term(currentTerm)
                .leaderId(leaderId)
                .prevLogIndex(prevLogIndex)
                .prevLogTerm(prevLogTerm)
                .entries(entries)
                .leaderCommit(logStore.getCommitIndex())
                .build();

        transport.send(targetNodeId, request, AppendEntriesResponse.class)
                .thenAccept(response -> handleAppendEntriesResponse(targetNodeId, response))
                .exceptionally(ex -> {
                    log.debug("AppendEntries to node={} failed: {}", targetNodeId, ex.getMessage());
                    return null;
                });
    }

    /**
     * 处理 AppendEntries 响应
     */
    private void handleAppendEntriesResponse(String nodeId, AppendEntriesResponse response) {
        // 如果响应的任期更高，回退为 Follower
        if (response.getTerm() > currentTerm) {
            election.becomeFollower(response.getTerm());
            stopHeartbeat();
            return;
        }

        if (response.isSuccess()) {
            // 成功：更新 nextIndex 和 matchIndex
            long newMatchIndex = response.getMatchIndex();
            matchIndexMap.put(nodeId, newMatchIndex);
            nextIndexMap.put(nodeId, newMatchIndex + 1);

            // 尝试推进 commitIndex
            advanceCommitIndex();
        } else {
            // 失败：回退 nextIndex
            Long nextIdx = nextIndexMap.get(nodeId);
            if (nextIdx != null && nextIdx > 1) {
                nextIndexMap.put(nodeId, nextIdx - 1);
                log.debug("Decremented nextIndex for node={} to {}", nodeId, nextIdx - 1);
            }
        }
    }

    /**
     * 推进 commitIndex
     * 如果存在 N 使得 N > commitIndex，且多数 matchIndex[i] >= N
     * 且 log[N].term == currentTerm，则提交 N
     */
    private void advanceCommitIndex() {
        long commitIndex = logStore.getCommitIndex();
        for (long n = commitIndex + 1; n <= logStore.getLastIndex(); n++) {
            LogEntry entry = logStore.get(n);
            if (entry == null || entry.getTerm() != currentTerm) {
                continue;
            }

            // 统计 matchIndex >= n 的节点数（包括自己）
            int replications = 1; // 自己
            for (Long matchIdx : matchIndexMap.values()) {
                if (matchIdx >= n) {
                    replications++;
                }
            }

            if (replications > clusterSize / 2) {
                logStore.setCommitIndex(n);
                if (commitIndexAdvancedCallback != null) {
                    commitIndexAdvancedCallback.run();
                }
                log.debug("Advanced commitIndex to {}", n);
            }
        }
    }
}
