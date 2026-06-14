package lilac.rpcframework.cluster;

/**
 * 集群状态变更监听器
 */
public interface ClusterStateListener {

    /**
     * Leader 变更时回调
     * @param newLeaderId 新 Leader 的节点ID
     */
    void onLeaderChange(String newLeaderId);

    /**
     * 集群成员变更时回调
     */
    void onMembershipChange();
}
