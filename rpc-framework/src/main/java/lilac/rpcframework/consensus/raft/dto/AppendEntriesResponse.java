package lilac.rpcframework.consensus.raft.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * Raft 追加日志 RPC 响应
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class AppendEntriesResponse implements Serializable {

    private static final long serialVersionUID = 1L;

    /** 当前任期号，用于 Leader 更新自己 */
    private long term;

    /** 是否追加成功 */
    private boolean success;

    /** Follower 的最后日志索引（用于快速回退优化） */
    private long matchIndex;
}
