package lilac.rpcframework.consensus.paxos.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Paxos Phase 1 Prepare 请求
 * Proposer 向 Acceptors 发起 Prepare
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PrepareRequest {

    /** 提案编号（全局递增） */
    private long proposalNumber;

    /** 提案者ID */
    private String proposerId;

    /** 实例ID（Multi-Paxos 中的日志索引） */
    private long instanceId;
}
