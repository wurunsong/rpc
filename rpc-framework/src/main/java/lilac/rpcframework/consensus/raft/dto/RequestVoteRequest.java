package lilac.rpcframework.consensus.raft.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * Raft 请求投票 RPC 请求
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class RequestVoteRequest implements Serializable {

    private static final long serialVersionUID = 1L;

    /** 候选人的任期号 */
    private long term;

    /** 候选人ID */
    private String candidateId;

    /** 候选人最后一条日志的索引 */
    private long lastLogIndex;

    /** 候选人最后一条日志的任期 */
    private long lastLogTerm;
}
