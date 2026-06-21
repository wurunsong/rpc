package lilac.rpcframework.consensus.paxos.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * Paxos Phase 2 Accept 响应
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class AcceptResponse implements Serializable {

    private static final long serialVersionUID = 1L;

    /** 提案编号 */
    private long proposalNumber;

    /** 是否接受 */
    private boolean accepted;

    /** 响应者节点ID */
    private String acceptorId;
}
