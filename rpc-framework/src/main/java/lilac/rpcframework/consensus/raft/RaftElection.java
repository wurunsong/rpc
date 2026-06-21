package lilac.rpcframework.consensus.raft;

import lilac.rpcframework.consensus.raft.dto.RequestVoteRequest;
import lilac.rpcframework.consensus.raft.dto.RequestVoteResponse;
import lilac.rpcframework.consensus.store.ConsensusLogStore;
import lilac.rpcframework.consensus.transport.ConsensusTransport;
import lombok.extern.slf4j.Slf4j;

import java.util.Map;
import java.util.Random;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Raft 选举管理器
 * 负责 Leader 选举的核心逻辑：
 * - 选举超时触发
 * - 发起 RequestVote
 * - 收集投票
 * - 状态转换
 */
@Slf4j
public class RaftElection {

    private final String selfId;
    private final ConsensusTransport transport;
    private final ConsensusLogStore logStore;

    /** 当前节点状态 */
    private volatile RaftState state = RaftState.FOLLOWER;

    /** 当前任期号 */
    private final AtomicLong currentTerm = new AtomicLong(0);

    /** 当前任期内投票给的候选人ID */
    private volatile String votedFor = null;

    /** 当前Leader的ID */
    private volatile String leaderId = null;

    /** 收到的投票数（Candidate 状态使用） */
    private final AtomicLong votesReceived = new AtomicLong(0);

    /** 集群总节点数 */
    private final int clusterSize;

    /** 选举超时时间基线（毫秒） */
    private final long electionTimeoutMs;

    /** 选举超时定时器 */
    private ScheduledFuture<?> electionTimer;

    /** 定时调度器 */
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "raft-election-timer");
        t.setDaemon(true);
        return t;
    });

    /** 选举超时回调（供 RaftNode 使用） */
    private Runnable onElectionTimeout;

    /** 选举成功的回调 */
    private Runnable onBecomeLeader;

    private final Random random = new Random();

    public RaftElection(String selfId, ConsensusTransport transport,
                        ConsensusLogStore logStore, int clusterSize, long electionTimeoutMs) {
        this.selfId = selfId;
        this.transport = transport;
        this.logStore = logStore;
        this.clusterSize = clusterSize;
        this.electionTimeoutMs = electionTimeoutMs;
    }

    /**
     * 启动选举定时器
     */
    public void start() {
        resetElectionTimer();
        log.info("RaftElection started for node={}", selfId);
    }

    /**
     * 停止选举定时器
     */
    public void stop() {
        if (electionTimer != null) {
            electionTimer.cancel(false);
        }
        scheduler.shutdown();
        log.info("RaftElection stopped for node={}", selfId);
    }

    /**
     * 重置选举超时定时器
     * 收到 Leader 心跳或投票后调用
     */
    public void resetElectionTimer() {
        if (electionTimer != null) {
            electionTimer.cancel(false);
        }
        // 随机化选举超时，避免分票
        long timeout = electionTimeoutMs + random.nextInt((int) (electionTimeoutMs / 2));
        electionTimer = scheduler.schedule(() -> {
            if (state != RaftState.LEADER) {
                log.info("Election timeout for node={}, state={}", selfId, state);
                if (onElectionTimeout != null) {
                    onElectionTimeout.run();
                }
            }
        }, timeout, TimeUnit.MILLISECONDS);
    }

    /**
     * 发起选举
     * 节点转换为 Candidate，自增任期，投自己一票，向其他节点请求投票
     */
    public void startElection() {
        state = RaftState.CANDIDATE;
        long newTerm = currentTerm.incrementAndGet();
        votedFor = selfId;
        votesReceived.set(1); // 投自己一票
        leaderId = null;

        log.info("Node={} starts election for term={}", selfId, newTerm);

        if (votesReceived.get() > clusterSize / 2) {
            becomeLeader();
            return;
        }

        // 构造 RequestVote 请求
        RequestVoteRequest request = RequestVoteRequest.builder()
                .term(newTerm)
                .candidateId(selfId)
                .lastLogIndex(logStore.getLastIndex())
                .lastLogTerm(logStore.getLastTerm())
                .build();

        // 向所有其他节点请求投票
        for (int i = 0; i < clusterSize; i++) {
            String targetNodeId = "node" + (i + 1);
            if (targetNodeId.equals(selfId)) continue;

            transport.send(targetNodeId, request, RequestVoteResponse.class)
                    .thenAccept(response -> handleVoteResponse(response, newTerm))
                    .exceptionally(ex -> {
                        log.debug("RequestVote to node={} failed: {}", targetNodeId, ex.getMessage());
                        return null;
                    });
        }

        // 重新启动选举定时器（如果在选举超时前没赢得选举）
        resetElectionTimer();
    }

    /**
     * 处理投票响应
     */
    private synchronized void handleVoteResponse(RequestVoteResponse response, long electionTerm) {
        // 如果已经不是 Candidate 或者任期已经变化，忽略
        if (state != RaftState.CANDIDATE || currentTerm.get() != electionTerm) {
            return;
        }

        // 如果响应中的任期更高，回退为 Follower
        if (response.getTerm() > currentTerm.get()) {
            becomeFollower(response.getTerm());
            return;
        }

        if (response.isVoteGranted()) {
            long votes = votesReceived.incrementAndGet();
            log.debug("Node={} received vote, total votes={}, majority={}", selfId, votes, clusterSize / 2 + 1);

            // 获得多数票，成为 Leader
            if (votes > clusterSize / 2) {
                becomeLeader();
            }
        }
    }

    /**
     * 处理 RequestVote 请求
     */
    public synchronized RequestVoteResponse handleRequestVote(RequestVoteRequest request) {
        // 如果请求的任期更高，更新自己的任期并回退为 Follower
        if (request.getTerm() > currentTerm.get()) {
            becomeFollower(request.getTerm());
        }

        boolean voteGranted = false;
        if (request.getTerm() >= currentTerm.get()) {
            // 投票条件：(1) 没投给别人 (2) 候选人的日志至少和自己一样新
            if ((votedFor == null || votedFor.equals(request.getCandidateId()))
                    && isLogUpToDate(request.getLastLogTerm(), request.getLastLogIndex())) {
                votedFor = request.getCandidateId();
                voteGranted = true;
                resetElectionTimer(); // 投票后重置选举超时
                log.info("Node={} voted for {} in term={}", selfId, request.getCandidateId(), request.getTerm());
            }
        }

        return RequestVoteResponse.builder()
                .term(currentTerm.get())
                .voteGranted(voteGranted)
                .build();
    }

    /**
     * 检查候选人的日志是否至少和自己一样新
     * Raft 论文 5.4.1 节的选举限制
     */
    private boolean isLogUpToDate(long lastLogTerm, long lastLogIndex) {
        if (logStore.getLastTerm() != lastLogTerm) {
            return lastLogTerm > logStore.getLastTerm();
        }
        return lastLogIndex >= logStore.getLastIndex();
    }

    /**
     * 成为 Leader
     */
    private void becomeLeader() {
        state = RaftState.LEADER;
        leaderId = selfId;
        log.info("Node={} becomes LEADER for term={}", selfId, currentTerm.get());

        // 取消选举定时器（Leader 不需要选举超时）
        if (electionTimer != null) {
            electionTimer.cancel(false);
        }

        if (onBecomeLeader != null) {
            onBecomeLeader.run();
        }
    }

    /**
     * 成为 Follower
     */
    public void becomeFollower(long newTerm) {
        if (newTerm > currentTerm.get()) {
            currentTerm.set(newTerm);
        }
        state = RaftState.FOLLOWER;
        votedFor = null;
        leaderId = null;
        resetElectionTimer();
        log.info("Node={} becomes FOLLOWER, term={}", selfId, currentTerm.get());
    }

    // ---- Getters and Setters ----

    public RaftState getState() {
        return state;
    }

    public long getCurrentTerm() {
        return currentTerm.get();
    }

    public String getVotedFor() {
        return votedFor;
    }

    public String getLeaderId() {
        return leaderId;
    }

    public void setLeaderId(String leaderId) {
        this.leaderId = leaderId;
    }

    public void setOnElectionTimeout(Runnable onElectionTimeout) {
        this.onElectionTimeout = onElectionTimeout;
    }

    public void setOnBecomeLeader(Runnable onBecomeLeader) {
        this.onBecomeLeader = onBecomeLeader;
    }
}
