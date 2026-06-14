package lilac.rpcframework.consensus.paxos.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Paxos Learn 响应
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class LearnResponse {

    /** 实例ID */
    private long instanceId;

    /** 是否学习成功 */
    private boolean success;

    /** 响应者节点ID */
    private String learnerId;
}
