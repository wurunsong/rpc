package lilac.rpcframework.consensus.paxos;

import lilac.rpcframework.consensus.paxos.dto.*;
import lombok.extern.slf4j.Slf4j;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Paxos Acceptor 角色
 * 负责：
 * - 处理 Prepare 请求，承诺不再接受编号更小的提案
 * - 处理 Accept 请求，接受提案并持久化
 */
@Slf4j
public class PaxosAcceptor {

    private final String acceptorId;

    /** 每个实例已承诺的最小提案编号：instanceId -> promisedProposalNumber */
    private final Map<Long, Long> promisedNumbers = new ConcurrentHashMap<>();

    /** 每个实例已接受的提案编号：instanceId -> acceptedProposalNumber */
    private final Map<Long, Long> acceptedNumbers = new ConcurrentHashMap<>();

    /** 每个实例已接受的值：instanceId -> acceptedValue */
    private final Map<Long, byte[]> acceptedValues = new ConcurrentHashMap<>();

    public PaxosAcceptor(String acceptorId) {
        this.acceptorId = acceptorId;
    }

    /**
     * 处理 Prepare 请求 (Phase 1)
     * 如果提案编号 >= 已承诺的编号，则承诺并返回已接受的信息
     */
    public PrepareResponse handlePrepare(PrepareRequest request) {
        long instanceId = request.getInstanceId();
        long proposalNumber = request.getProposalNumber();

        long promisedNum = promisedNumbers.getOrDefault(instanceId, 0L);

        if (proposalNumber >= promisedNum) {
            // 承诺此编号
            promisedNumbers.put(instanceId, proposalNumber);

            long acceptedNum = acceptedNumbers.getOrDefault(instanceId, 0L);
            byte[] acceptedVal = acceptedValues.get(instanceId);

            log.debug("Acceptor={} PROMISED proposal={} for instance={}",
                    acceptorId, proposalNumber, instanceId);

            return PrepareResponse.builder()
                    .proposalNumber(proposalNumber)
                    .promised(true)
                    .acceptedProposalNumber(acceptedNum)
                    .acceptedValue(acceptedVal)
                    .acceptorId(acceptorId)
                    .build();
        } else {
            // 拒绝
            log.debug("Acceptor={} REJECTED proposal={} for instance={}, promised={}",
                    acceptorId, proposalNumber, instanceId, promisedNum);

            return PrepareResponse.builder()
                    .proposalNumber(proposalNumber)
                    .promised(false)
                    .acceptorId(acceptorId)
                    .build();
        }
    }

    /**
     * 处理 Accept 请求 (Phase 2)
     * 如果提案编号 >= 已承诺的编号，则接受此提案
     */
    public AcceptResponse handleAccept(AcceptRequest request) {
        long instanceId = request.getInstanceId();
        long proposalNumber = request.getProposalNumber();

        long promisedNum = promisedNumbers.getOrDefault(instanceId, 0L);

        if (proposalNumber >= promisedNum) {
            // 接受此提案
            acceptedNumbers.put(instanceId, proposalNumber);
            acceptedValues.put(instanceId, request.getValue());
            // 更新承诺编号
            promisedNumbers.put(instanceId, proposalNumber);

            log.debug("Acceptor={} ACCEPTED proposal={} for instance={}",
                    acceptorId, proposalNumber, instanceId);

            return AcceptResponse.builder()
                    .proposalNumber(proposalNumber)
                    .accepted(true)
                    .acceptorId(acceptorId)
                    .build();
        } else {
            log.debug("Acceptor={} REJECTED accept proposal={} for instance={}, promised={}",
                    acceptorId, proposalNumber, instanceId, promisedNum);

            return AcceptResponse.builder()
                    .proposalNumber(proposalNumber)
                    .accepted(false)
                    .acceptorId(acceptorId)
                    .build();
        }
    }

    /**
     * 获取已接受的值
     */
    public byte[] getAcceptedValue(long instanceId) {
        return acceptedValues.get(instanceId);
    }

    /**
     * 获取已接受的提案编号
     */
    public long getAcceptedNumber(long instanceId) {
        return acceptedNumbers.getOrDefault(instanceId, 0L);
    }
}
