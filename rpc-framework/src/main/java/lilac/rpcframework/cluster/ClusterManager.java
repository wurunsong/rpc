package lilac.rpcframework.cluster;

import lilac.rpcframework.consensus.ClusterMetadata;

import java.util.List;

/**
 * 集群管理接口
 * 管理共识集群的生命周期和状态
 */
public interface ClusterManager {

    /**
     * 启动集群，加入共识组
     */
    void startCluster();

    /**
     * 关闭集群，离开共识组
     */
    void shutdownCluster();

    /**
     * 当前节点是否是 Leader
     */
    boolean isLeader();

    /**
     * 获取集群元数据
     */
    ClusterMetadata getClusterMetadata();

    /**
     * 获取 Leader 节点的 RPC 地址
     * @return Leader 的 host:port，无 Leader 时返回 null
     */
    String getLeaderRpcAddress();

    /**
     * 添加集群状态监听器
     */
    void addClusterStateListener(ClusterStateListener listener);
}