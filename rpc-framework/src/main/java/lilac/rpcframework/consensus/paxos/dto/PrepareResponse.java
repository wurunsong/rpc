package lilac.rpcframework.consensus.paxos.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * Paxos Phase 1 Prepare 响应
 * Acceptor 承诺不再接受编号更小的提案
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PrepareResponse implements Serializable {

    private static final long serialVersionUID = 1L;

    /** 承诺的提案编号 */
    private long proposalNumber;

    /** 是否承诺（编号足够大则承诺） */
    private boolean promised;

    /** 已接受的提案编号（如果有的话） */
    private long acceptedProposalNumber;

    /** 已接受的提案值（如果有的话） */
    private byte[] acceptedValue;

    /** 响应者节点ID */
    private String acceptorId;
}
