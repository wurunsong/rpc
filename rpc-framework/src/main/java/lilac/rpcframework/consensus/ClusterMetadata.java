package lilac.rpcframework.consensus;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

/**
 * 集群元数据
 * 描述共识集群的当前状态
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ClusterMetadata {

    /** 当前Leader节点ID */
    private String leaderId;

    /** 所有集群成员 */
    private List<NodeInfo> members;

    /** 当前节点ID */
    private String selfId;

    /**
     * 节点信息
     */
    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class NodeInfo {

        /** 节点ID */
        private String nodeId;

        /** 节点地址 */
        private String host;

        /** 共识协议通信端口 */
        private int consensusPort;

        /** RPC 服务端口 */
        private int rpcPort;

        /** 节点是否存活 */
        private boolean alive;
    }
}
