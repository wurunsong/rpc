package lilac.rpcframework.cluster;

import lilac.rpcframework.config.yaml.LoadRpcFrameworkYamlConfig;
import lilac.rpcframework.config.yaml.field.ConsensusYamlConfig;
import lilac.rpcframework.config.yaml.field.TopYamlConfig;
import lilac.rpcframework.consensus.ConsensusBootstrap;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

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
    private final ConsensusBootstrap consensusBootstrap = ConsensusBootstrap.getInstance();

    /**
     * 检查是否启用了集群模式
     */
    public boolean isClusterModeEnabled() {
        ConsensusYamlConfig consensusConfig = yamlConfig.getLilacRpc().getConsensus();
        boolean hasConsensusConfig = consensusConfig != null
                && consensusConfig.getProtocol() != null
                && !consensusConfig.getProtocol().isEmpty();
        boolean usesConsensusRegistry = yamlConfig.getLilacRpc().getRegistry() != null
                && "consensus".equalsIgnoreCase(yamlConfig.getLilacRpc().getRegistry().getType());
        return hasConsensusConfig || usesConsensusRegistry;
    }

    /**
     * 启动集群模式
     */
    public void startCluster() {
        if (!isClusterModeEnabled()) {
            log.info("Cluster mode not enabled, skipping");
            return;
        }

        consensusBootstrap.start();
        clusterManager = consensusBootstrap.getClusterManager();
        clusterModeEnabled = true;

        log.info("Cluster mode started with protocol={}", consensusBootstrap.getConsensusConfig().getProtocol());
    }

    /**
     * 停止集群模式
     */
    public void stopCluster() {
        if (consensusBootstrap.isStarted()) {
            consensusBootstrap.shutdown();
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
}
