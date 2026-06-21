package lilac.rpcframework.consensus.paxos.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * Paxos Phase 1 Prepare 请求
 * Proposer 向 Acceptors 发起 Prepare
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PrepareRequest implements Serializable {

    private static final long serialVersionUID = 1L;

    /** 提案编号（全局递增） */
    private long proposalNumber;

    /** 提案者ID */
    private String proposerId;

    /** 实例ID（Multi-Paxos 中的日志索引） */
    private long instanceId;
}
