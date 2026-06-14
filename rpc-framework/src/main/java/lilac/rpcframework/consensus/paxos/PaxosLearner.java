package lilac.rpcframework.consensus.paxos;

import lilac.rpcframework.consensus.CommitListener;
import lilac.rpcframework.consensus.LogEntry;
import lilac.rpcframework.consensus.paxos.dto.LearnRequest;
import lilac.rpcframework.consensus.statemachine.ConsensusStateMachine;
import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Paxos Learner 角色
 * 负责：
 * - 学习被选定的值
 * - 应用到状态机
 * - 通知提交监听器
 */
@Slf4j
public class PaxosLearner {

    private final String learnerId;
    private final ConsensusStateMachine stateMachine;

    /** 已学习的实例：instanceId -> learnedValue */
    private final Map<Long, byte[]> learnedValues = new ConcurrentHashMap<>();

    /** 已学习的最高实例ID */
    private volatile long highestLearnedInstanceId = 0;

    /** 提交监听器列表 */
    private final List<CommitListener> commitListeners = new CopyOnWriteArrayList<>();

    public PaxosLearner(String learnerId, ConsensusStateMachine stateMachine) {
        this.learnerId = learnerId;
        this.stateMachine = stateMachine;
    }

    /**
     * 学习一个被选定的值
     * 当 Proposer 收到多数 Accept 后调用
     */
    public void learn(long instanceId, long proposalNumber, byte[] value) {
        if (learnedValues.containsKey(instanceId)) {
            log.debug("Learner={} already learned instance={}", learnerId, instanceId);
            return;
        }

        learnedValues.put(instanceId, value);
        if (instanceId > highestLearnedInstanceId) {
            highestLearnedInstanceId = instanceId;
        }

        log.info("Learner={} learned instance={}, proposalNumber={}", learnerId, instanceId, proposalNumber);

        // 应用到状态机
        LogEntry entry = LogEntry.builder()
                .index(instanceId)
                .term(proposalNumber)
                .type(LogEntry.EntryType.COMMAND)
                .data(value)
                .build();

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

    /**
     * 处理 Learn 请求
     */
    public void handleLearn(LearnRequest request) {
        learn(request.getInstanceId(), request.getProposalNumber(), request.getValue());
    }

    /**
     * 获取已学习的值
     */
    public byte[] getLearnedValue(long instanceId) {
        return learnedValues.get(instanceId);
    }

    /**
     * 获取已学习的最高实例ID
     */
    public long getHighestLearnedInstanceId() {
        return highestLearnedInstanceId;
    }

    /**
     * 添加提交监听器
     */
    public void addCommitListener(CommitListener listener) {
        commitListeners.add(listener);
    }
}
