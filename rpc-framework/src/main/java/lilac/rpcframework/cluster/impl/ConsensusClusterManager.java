package lilac.rpcframework.cluster.impl;

import lilac.rpcframework.cluster.ClusterManager;
import lilac.rpcframework.cluster.ClusterMember;
import lilac.rpcframework.cluster.ClusterStateListener;
import lilac.rpcframework.consensus.ClusterMetadata;
import lilac.rpcframework.consensus.ConsensusConfig;
import lilac.rpcframework.consensus.ConsensusProtocol;
import lilac.rpcframework.extension.ExtensionLoader;
import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * 通用集群管理器
 * 基于 ConsensusProtocol 提供集群管理能力
 * 不绑定特定共识算法（Raft/Paxos 均可使用）
 */
@Slf4j
public class ConsensusClusterManager implements ClusterManager {

    private final ConsensusProtocol consensusProtocol;
    private final ConsensusConfig config;
    private final List<ClusterStateListener> listeners = new CopyOnWriteArrayList<>();
    private volatile boolean started = false;

    public ConsensusClusterManager(ConsensusConfig config) {
        this(config, Objects.requireNonNull(
                ExtensionLoader.getExtensionLoader(ConsensusProtocol.class))
                .getExtension(config.getProtocol()));
    }

    public ConsensusClusterManager(ConsensusConfig config, ConsensusProtocol consensusProtocol) {
        this.config = config;
        this.consensusProtocol = consensusProtocol;
    }

    @Override
    public void startCluster() {
        if (started) {
            return;
        }
        consensusProtocol.init(config);
        started = true;
        log.info("Cluster started, nodeId={}, protocol={}", config.getSelfId(), config.getProtocol());
    }

    @Override
    public void shutdownCluster() {
        if (!started) {
            return;
        }
        consensusProtocol.shutdown();
        started = false;
        log.info("Cluster shutdown, nodeId={}", config.getSelfId());
    }

    @Override
    public boolean isLeader() {
        return consensusProtocol.isLeader();
    }

    @Override
    public ClusterMetadata getClusterMetadata() {
        return consensusProtocol.getClusterMetadata();
    }

    @Override
    public String getLeaderRpcAddress() {
        ClusterMetadata metadata = getClusterMetadata();
        if (metadata == null || metadata.getLeaderId() == null) {
            return null;
        }

        // 从集群成员中查找 Leader 的 RPC 地址
        if (metadata.getMembers() != null) {
            for (ClusterMetadata.NodeInfo member : metadata.getMembers()) {
                if (metadata.getLeaderId().equals(member.getNodeId())) {
                    return member.getHost() + ":" + member.getRpcPort();
                }
            }
        }
        return null;
    }

    @Override
    public void addClusterStateListener(ClusterStateListener listener) {
        listeners.add(listener);
    }

    public ConsensusProtocol getConsensusProtocol() {
        return consensusProtocol;
    }
}
