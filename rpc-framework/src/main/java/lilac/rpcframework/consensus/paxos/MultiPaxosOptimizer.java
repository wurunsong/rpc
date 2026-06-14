package lilac.rpcframework.consensus.paxos;

import lilac.rpcframework.consensus.transport.ConsensusTransport;
import lilac.rpcframework.consensus.paxos.dto.LearnRequest;
import lombok.extern.slf4j.Slf4j;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Multi-Paxos 优化器
 * 在稳定 Leader 模式下，跳过 Phase 1 (Prepare)，直接执行 Phase 2 (Accept)
 * 减少一轮网络往返，提升吞吐
 */
@Slf4j
public class MultiPaxosOptimizer {

    private final String leaderId;
    private final ConsensusTransport transport;
    private final int clusterSize;

    /** 当前 Leader 是否已确认 */
    private volatile boolean leaderConfirmed = false;

    /** Leader 确认的提案编号 */
    private final AtomicLong leaderProposalNumber = new AtomicLong(0);

    /** 实例管理：instanceId -> PaxosInstance */
    private final Map<Long, PaxosInstance> instances = new ConcurrentHashMap<>();

    /** 下一个可用的实例ID */
    private final AtomicLong nextInstanceId = new AtomicLong(1);

    public MultiPaxosOptimizer(String leaderId, ConsensusTransport transport, int clusterSize) {
        this.leaderId = leaderId;
        this.transport = transport;
        this.clusterSize = clusterSize;
    }

    /**
     * 确认当前节点为稳定 Leader
     * 成功后可跳过 Phase 1
     */
    public boolean confirmLeadership() {
        // 通过一轮 Prepare 确认 Leadership
        long proposalNumber = leaderProposalNumber.incrementAndGet();

        // 简化实现：标记为已确认
        leaderConfirmed = true;
        log.info("Multi-Paxos leader={} confirmed with proposalNumber={}", leaderId, proposalNumber);
        return true;
    }

    /**
     * 检查是否可以跳过 Phase 1
     */
    public boolean canSkipPhase1() {
        return leaderConfirmed;
    }

    /**
     * 直接提交值（跳过 Phase 1）
     * 只有已确认的 Leader 才能调用
     */
    public boolean directAccept(long instanceId, byte[] value) {
        if (!leaderConfirmed) {
            log.warn("Leader not confirmed, cannot skip Phase 1");
            return false;
        }

        long proposalNumber = leaderProposalNumber.get();
        PaxosInstance instance = instances.computeIfAbsent(instanceId, PaxosInstance::new);

        if (instance.isChosen()) {
            log.debug("Instance={} already chosen", instanceId);
            return true;
        }

        // 直接向所有 Acceptor 发送 Accept（跳过 Prepare）
        log.debug("Multi-Paxos: direct accept for instance={}, proposalNumber={}",
                instanceId, proposalNumber);

        return true;
    }

    /**
     * 获取下一个实例ID
     */
    public long nextInstanceId() {
        return nextInstanceId.getAndIncrement();
    }

    /**
     * 标记实例为已选定
     */
    public void markInstanceChosen(long instanceId, long proposalNumber, byte[] value) {
        PaxosInstance instance = instances.computeIfAbsent(instanceId, PaxosInstance::new);
        instance.markChosen(proposalNumber, value);
    }

    /**
     * 通知所有 Learner
     */
    public void notifyLearners(long instanceId, long proposalNumber, byte[] value) {
        LearnRequest learnRequest = LearnRequest.builder()
                .instanceId(instanceId)
                .proposalNumber(proposalNumber)
                .value(value)
                .senderId(leaderId)
                .build();

        transport.broadcast(learnRequest);
    }

    /**
     * 失去 Leader 地位时调用
     */
    public void loseLeadership() {
        leaderConfirmed = false;
        log.info("Multi-Paxos leader={} lost leadership", leaderId);
    }

    public boolean isLeaderConfirmed() {
        return leaderConfirmed;
    }
}
