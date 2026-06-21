package lilac.rpcframework.consensus.raft.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * Raft 请求投票 RPC 响应
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class RequestVoteResponse implements Serializable {

    private static final long serialVersionUID = 1L;

    /** 当前任期号，用于候选人更新自己 */
    private long term;

    /** 是否投票给候选人 */
    private boolean voteGranted;
}
