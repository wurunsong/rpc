package lilac.rpcframework.cluster;

import lilac.rpcframework.consensus.ClusterMetadata;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 集群成员信息
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ClusterMember {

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

    /**
     * 获取 RPC 服务完整地址
     */
    public String getRpcAddress() {
        return host + ":" + rpcPort;
    }

    /**
     * 获取共识协议完整地址
     */
    public String getConsensusAddress() {
        return host + ":" + consensusPort;
    }

    /**
     * 从 ClusterMetadata.NodeInfo 转换
     */
    public static ClusterMember fromNodeInfo(ClusterMetadata.NodeInfo nodeInfo) {
        return ClusterMember.builder()
                .nodeId(nodeInfo.getNodeId())
                .host(nodeInfo.getHost())
                .consensusPort(nodeInfo.getConsensusPort())
                .rpcPort(nodeInfo.getRpcPort())
                .alive(nodeInfo.isAlive())
                .build();
    }
}
