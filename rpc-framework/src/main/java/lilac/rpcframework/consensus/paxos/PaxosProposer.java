package lilac.rpcframework.consensus.paxos;

import lilac.rpcframework.consensus.transport.ConsensusTransport;
import lilac.rpcframework.consensus.paxos.dto.*;
import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Paxos Proposer 角色
 * 负责发起提案，执行两阶段提交：
 * Phase 1: Prepare — 向多数 Acceptor 发起 Prepare
 * Phase 2: Accept — 收到多数 Promise 后发起 Accept
 */
@Slf4j
public class PaxosProposer {

    private final String proposerId;
    private final ConsensusTransport transport;
    private final int clusterSize;

    /** 提案编号生成器（全局递增） */
    private final AtomicLong proposalNumberGenerator = new AtomicLong(0);

    /** 当前正在进行的提案：instanceId -> ProposeContext */
    private final ConcurrentMap<Long, ProposeContext> ongoingProposals = new ConcurrentHashMap<>();

    public PaxosProposer(String proposerId, ConsensusTransport transport, int clusterSize) {
        this.proposerId = proposerId;
        this.transport = transport;
        this.clusterSize = clusterSize;
    }

    /**
     * 发起提案（两阶段）
     * @param instanceId 实例ID
     * @param value 提案值
     * @return 提案结果的 Future
     */
    public CompletableFuture<Boolean> propose(long instanceId, byte[] value) {
        long proposalNumber = nextProposalNumber();
        ProposeContext ctx = new ProposeContext(instanceId, proposalNumber, value);
        ongoingProposals.put(instanceId, ctx);

        CompletableFuture<Boolean> result = ctx.getResult();

        // Phase 1: Prepare
        sendPrepare(instanceId, proposalNumber, ctx);

        return result;
    }

    /**
     * 生成下一个提案编号
     * 编号格式：round * clusterSize + nodeIdOffset，保证全局唯一且递增
     */
    private long nextProposalNumber() {
        return proposalNumberGenerator.incrementAndGet() * clusterSize + getNodeIdOffset();
    }

    private int getNodeIdOffset() {
        try {
            return Integer.parseInt(proposerId.replace("node", "")) - 1;
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    /**
     * Phase 1: 向所有 Acceptor 发送 Prepare
     */
    private void sendPrepare(long instanceId, long proposalNumber, ProposeContext ctx) {
        PrepareRequest request = PrepareRequest.builder()
                .proposalNumber(proposalNumber)
                .proposerId(proposerId)
                .instanceId(instanceId)
                .build();

        int majority = clusterSize / 2 + 1;

        for (int i = 0; i < clusterSize; i++) {
            String targetNodeId = "node" + (i + 1);

            transport.send(targetNodeId, request, PrepareResponse.class)
                    .thenAccept(response -> handlePrepareResponse(instanceId, ctx, response, majority))
                    .exceptionally(ex -> {
                        log.debug("Prepare to node={} failed: {}", targetNodeId, ex.getMessage());
                        return null;
                    });
        }
    }

    /**
     * 处理 Prepare 响应
     */
    private synchronized void handlePrepareResponse(long instanceId, ProposeContext ctx,
                                                    PrepareResponse response, int majority) {
        if (ctx.isCompleted()) return;

        if (response.isPromised()) {
            ctx.addPromise(response);

            // 如果有 Acceptor 已经接受了某个值，需要使用最高编号的已接受值
            if (response.getAcceptedValue() != null
                    && response.getAcceptedProposalNumber() > ctx.getHighestAcceptedProposalNumber()) {
                ctx.setProposedValue(response.getAcceptedValue());
                ctx.setHighestAcceptedProposalNumber(response.getAcceptedProposalNumber());
            }

            // 收到多数 Promise，进入 Phase 2
            if (ctx.getPromiseCount() >= majority) {
                log.info("Proposer={} got majority promises for instance={}, sending Accept",
                        proposerId, instanceId);
                sendAccept(instanceId, ctx);
            }
        }
    }

    /**
     * Phase 2: 向所有 Acceptor 发送 Accept
     */
    private void sendAccept(long instanceId, ProposeContext ctx) {
        AcceptRequest request = AcceptRequest.builder()
                .proposalNumber(ctx.getProposalNumber())
                .value(ctx.getProposedValue())
                .proposerId(proposerId)
                .instanceId(instanceId)
                .build();

        int majority = clusterSize / 2 + 1;

        for (int i = 0; i < clusterSize; i++) {
            String targetNodeId = "node" + (i + 1);

            transport.send(targetNodeId, request, AcceptResponse.class)
                    .thenAccept(response -> handleAcceptResponse(instanceId, ctx, response, majority))
                    .exceptionally(ex -> {
                        log.debug("Accept to node={} failed: {}", targetNodeId, ex.getMessage());
                        return null;
                    });
        }
    }

    /**
     * 处理 Accept 响应
     */
    private synchronized void handleAcceptResponse(long instanceId, ProposeContext ctx,
                                                   AcceptResponse response, int majority) {
        if (ctx.isCompleted()) return;

        if (response.isAccepted()) {
            ctx.addAccept(response);

            // 收到多数 Accept，提案被选定
            if (ctx.getAcceptCount() >= majority) {
                log.info("Proposer={} proposal chosen for instance={}, proposalNumber={}",
                        proposerId, instanceId, ctx.getProposalNumber());
                ctx.setCompleted(true);
                ongoingProposals.remove(instanceId);
                ctx.getResult().complete(true);
            }
        }
    }

    /**
     * 提案上下文
     */
    private static class ProposeContext {
        private final long instanceId;
        private final long proposalNumber;
        private byte[] proposedValue;
        private final List<PrepareResponse> promises = new CopyOnWriteArrayList<>();
        private final List<AcceptResponse> accepts = new CopyOnWriteArrayList<>();
        private final CompletableFuture<Boolean> result;
        private volatile boolean completed = false;
        private long highestAcceptedProposalNumber = 0;

        ProposeContext(long instanceId, long proposalNumber, byte[] proposedValue) {
            this.instanceId = instanceId;
            this.proposalNumber = proposalNumber;
            this.proposedValue = proposedValue;
            this.result = new CompletableFuture<>();
        }

        int getPromiseCount() { return promises.size(); }
        int getAcceptCount() { return accepts.size(); }
        long getProposalNumber() { return proposalNumber; }
        byte[] getProposedValue() { return proposedValue; }
        void setProposedValue(byte[] value) { this.proposedValue = value; }
        CompletableFuture<Boolean> getResult() { return result; }
        boolean isCompleted() { return completed; }
        void setCompleted(boolean completed) { this.completed = completed; }
        long getHighestAcceptedProposalNumber() { return highestAcceptedProposalNumber; }
        void setHighestAcceptedProposalNumber(long n) { this.highestAcceptedProposalNumber = n; }
        void addPromise(PrepareResponse r) { promises.add(r); }
        void addAccept(AcceptResponse r) { accepts.add(r); }
    }
}
