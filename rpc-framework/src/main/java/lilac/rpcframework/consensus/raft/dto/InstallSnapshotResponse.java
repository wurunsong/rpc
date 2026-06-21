package lilac.rpcframework.consensus.raft.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * Raft 安装快照 RPC 响应
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class InstallSnapshotResponse implements Serializable {

    private static final long serialVersionUID = 1L;

    /** 当前任期号 */
    private long term;
}
