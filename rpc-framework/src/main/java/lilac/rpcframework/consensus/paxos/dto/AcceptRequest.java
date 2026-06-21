package lilac.rpcframework.consensus.paxos.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * Paxos Phase 2 Accept 请求
 * Proposer 向 Acceptors 发起 Accept
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class AcceptRequest implements Serializable {

    private static final long serialVersionUID = 1L;

    /** 提案编号 */
    private long proposalNumber;

    /** 提案值 */
    private byte[] value;

    /** 提案者ID */
    private String proposerId;

    /** 实例ID */
    private long instanceId;
}
