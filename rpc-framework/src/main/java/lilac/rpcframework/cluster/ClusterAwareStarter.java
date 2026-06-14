package lilac.rpcframework.cluster;

import lilac.rpcframework.cluster.ClusterManager;
import lilac.rpcframework.cluster.impl.ConsensusClusterManager;
import lilac.rpcframework.config.yaml.LoadRpcFrameworkYamlConfig;
import lilac.rpcframework.config.yaml.field.ConsensusYamlConfig;
import lilac.rpcframework.config.yaml.field.TopYamlConfig;
import lilac.rpcframework.consensus.ConsensusConfig;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/**
 * 集群模式感知组件
 * 负责在 Spring 容器启动时，根据 YAML 配置决定是否启用集群模式
 * 如果启用了 consensus 配置段，则自动启动共识集群
 */
@Slf4j
@Component
public class ClusterAwareStarter {

    private static final TopYamlConfig yamlConfig = LoadRpcFrameworkYamlConfig.loadFromYaml();

    private ClusterManager clusterManager;
    private boolean clusterModeEnabled = false;

    /**
     * 检查是否启用了集群模式
     */
    public boolean isClusterModeEnabled() {
        ConsensusYamlConfig consensusConfig = yamlConfig.getLilacRpc().getConsensus();
        return consensusConfig != null
                && consensusConfig.getProtocol() != null
                && !consensusConfig.getProtocol().isEmpty();
    }

    /**
     * 启动集群模式
     */
    public void startCluster() {
        if (!isClusterModeEnabled()) {
            log.info("Cluster mode not enabled, skipping");
            return;
        }

        ConsensusYamlConfig consensusConfig = yamlConfig.getLilacRpc().getConsensus();
        ConsensusConfig config = buildConsensusConfig(consensusConfig);

        clusterManager = new ConsensusClusterManager(config);
        clusterManager.startCluster();
        clusterModeEnabled = true;

        log.info("Cluster mode started with protocol={}", consensusConfig.getProtocol());
    }

    /**
     * 停止集群模式
     */
    public void stopCluster() {
        if (clusterManager != null) {
            clusterManager.shutdownCluster();
            clusterModeEnabled = false;
        }
    }

    /**
     * 获取集群管理器
     */
    public ClusterManager getClusterManager() {
        return clusterManager;
    }

    /**
     * 当前节点是否是 Leader
     */
    public boolean isLeader() {
        return clusterManager != null && clusterManager.isLeader();
    }

    /**
     * 获取 Leader 的 RPC 地址
     */
    public String getLeaderRpcAddress() {
        return clusterManager != null ? clusterManager.getLeaderRpcAddress() : null;
    }

    /**
     * 从 YAML 配置构建 ConsensusConfig
     */
    private ConsensusConfig buildConsensusConfig(ConsensusYamlConfig consensusConfig) {
        ConsensusYamlConfig.ClusterConfig cluster = consensusConfig.getCluster();

        // 构建集群成员字符串
        String clusterMembers = "";
        if (cluster != null && cluster.getMembers() != null) {
            clusterMembers = cluster.getMembers().stream()
                    .map(m -> m.getId() + ":" + m.getAddress() + ":" + m.getConsensusPort())
                    .collect(Collectors.joining(","));
        }

        return ConsensusConfig.builder()
                .protocol(consensusConfig.getProtocol())
                .selfId(cluster != null ? cluster.getSelfId() : "node1")
                .clusterMembers(clusterMembers)
                .electionTimeoutMs(consensusConfig.getElectionTimeoutMs())
                .heartbeatIntervalMs(consensusConfig.getHeartbeatIntervalMs())
                .logStoreType(consensusConfig.getLogStore())
                .transportType(consensusConfig.getTransport())
                .consensusPort(findSelfConsensusPort(cluster))
                .rpcPort(yamlConfig.getLilacRpc().getServerPort())
                .hostAddress(yamlConfig.getLilacRpc().getServerAddress())
                .build();
    }

    /**
     * 查找当前节点的共识端口
     */
    private int findSelfConsensusPort(ConsensusYamlConfig.ClusterConfig cluster) {
        if (cluster == null || cluster.getMembers() == null) return 10201;

        String selfId = cluster.getSelfId();
        for (ConsensusYamlConfig.MemberConfig member : cluster.getMembers()) {
            if (member.getId().equals(selfId)) {
                return member.getConsensusPort();
            }
        }
        return 10201;
    }
}