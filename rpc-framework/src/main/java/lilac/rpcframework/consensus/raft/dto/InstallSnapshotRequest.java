package lilac.rpcframework.consensus.raft.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Raft 安装快照 RPC 请求
 * 用于落后较多的 Follower 快速追赶日志
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class InstallSnapshotRequest {

    /** Leader 的任期号 */
    private long term;

    /** Leader ID */
    private String leaderId;

    /** 快照最后一条日志的索引 */
    private long lastIncludedIndex;

    /** 快照最后一条日志的任期 */
    private long lastIncludedTerm;

    /** 快照数据 */
    private byte[] data;

    /** 是否是最后一个分片 */
    private boolean done;
}
