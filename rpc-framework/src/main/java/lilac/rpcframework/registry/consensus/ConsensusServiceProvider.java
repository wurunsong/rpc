package lilac.rpcframework.registry.consensus;

import lilac.rpcframework.config.RpcServiceConfig;
import lilac.rpcframework.consensus.ConsensusBootstrap;
import lilac.rpcframework.consensus.ConsensusConfig;
import lilac.rpcframework.extension.ExtensionLoader;
import lilac.rpcframework.provider.ServiceProvider;
import lombok.extern.slf4j.Slf4j;

import java.net.InetSocketAddress;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 基于共识协议的 ServiceProvider
 * 与 ConsensusServiceRegistry 配合使用
 * 本地缓存 + 共识提交
 */
@Slf4j
public class ConsensusServiceProvider implements ServiceProvider {

    /** 本地服务缓存 */
    private final Map<String, Object> SERVICE_MAP = new ConcurrentHashMap<>();

    private final ConsensusBootstrap consensusBootstrap = ConsensusBootstrap.getInstance();

    private ConsensusServiceRegistry consensusServiceRegistry;

    private ConsensusConfig config;

    public ConsensusServiceProvider() {
        this.consensusServiceRegistry = (ConsensusServiceRegistry) Objects.requireNonNull(
                ExtensionLoader.getExtensionLoader(lilac.rpcframework.registry.ServiceRegistry.class))
                .getExtension("consensus");
    }

    /**
     * 初始化
     */
    public void init(ConsensusServiceRegistry registry, ConsensusConfig config) {
        this.consensusServiceRegistry = registry;
        this.config = config;
    }

    @Override
    public void addService(RpcServiceConfig config) {
        String rpcServiceName = config.getFullyExposeName();
        if (SERVICE_MAP.containsKey(rpcServiceName)) {
            return;
        }
        SERVICE_MAP.put(rpcServiceName, config.getService());
        log.debug("Added service locally: {}", rpcServiceName);
    }

    @Override
    public Object getService(String rpcServiceName) {
        if (rpcServiceName == null || rpcServiceName.isEmpty()) {
            log.error("rpcServiceName is null or empty");
            return null;
        }
        Object service = SERVICE_MAP.get(rpcServiceName);
        if (service == null) {
            log.error("No such service: {}", rpcServiceName);
        }
        return service;
    }

    @Override
    public void publishService(RpcServiceConfig config) {
        try {
            this.addService(config);

            ensureInitialized();
            if (consensusServiceRegistry != null && this.config != null) {
                InetSocketAddress address = new InetSocketAddress(
                        this.config.getHostAddress(),
                        this.config.getRpcPort());
                consensusServiceRegistry.register(config.getFullyExposeName(), address);
            }
        } catch (Exception e) {
            log.error("Publish service error: {}", e.getMessage());
        }
    }

    private void ensureInitialized() {
        if (this.config != null) {
            return;
        }
        consensusBootstrap.start();
        this.config = consensusBootstrap.getConsensusConfig();
    }
}
