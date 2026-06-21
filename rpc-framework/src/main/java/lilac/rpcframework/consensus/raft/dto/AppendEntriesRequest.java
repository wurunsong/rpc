package lilac.rpcframework.consensus.raft.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * Raft 追加日志 RPC 请求
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class AppendEntriesRequest implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Leader 的任期号 */
    private long term;

    /** Leader ID，用于 Follower 重定向 */
    private String leaderId;

    /** 新日志之前的日志索引 */
    private long prevLogIndex;

    /** prevLogIndex 对应的任期号 */
    private long prevLogTerm;

    /** 准备写入的日志条目（可能为空，表示心跳） */
    private byte[][] entries;

    /** 已经提交的日志索引 */
    private long leaderCommit;
}
