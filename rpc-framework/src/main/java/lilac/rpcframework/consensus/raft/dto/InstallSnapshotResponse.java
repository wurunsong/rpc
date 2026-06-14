package lilac.rpcframework.consensus.raft.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Raft 安装快照 RPC 响应
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class InstallSnapshotResponse {

    /** 当前任期号 */
    private long term;
}
