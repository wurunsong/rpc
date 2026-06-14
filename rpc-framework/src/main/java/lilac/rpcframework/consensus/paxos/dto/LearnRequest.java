package lilac.rpcframework.consensus.paxos.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Paxos Learn 请求
 * 当一个值被选定后，通知所有 Learner
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class LearnRequest {

    /** 实例ID */
    private long instanceId;

    /** 被选定的提案编号 */
    private long proposalNumber;

    /** 被选定的值 */
    private byte[] value;

    /** 发送者节点ID */
    private String senderId;
}
