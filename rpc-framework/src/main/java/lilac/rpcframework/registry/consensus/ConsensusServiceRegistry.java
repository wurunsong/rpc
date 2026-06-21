package lilac.rpcframework.registry.consensus;

import lilac.rpcframework.consensus.ConsensusBootstrap;
import lilac.rpcframework.consensus.ConsensusProtocol;
import lilac.rpcframework.consensus.statemachine.ServiceRegistryStateMachine;
import lilac.rpcframework.loadbalance.LoadBalance;
import lilac.rpcframework.registry.ServiceRegistry;
import lilac.rpcframework.remote.dto.RpcRequest;
import lombok.extern.slf4j.Slf4j;

import java.net.InetSocketAddress;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * 基于共识协议的服务注册中心
 * 替代 ZK/Nacos，通过 ConsensusProtocol 复制服务注册数据
 * 
 * 切换方式：在 YAML 中配置 registry.type=consensus
 */
@Slf4j
public class ConsensusServiceRegistry implements ServiceRegistry {

    private final ConsensusBootstrap consensusBootstrap = ConsensusBootstrap.getInstance();
    private final Set<String> localRegistrations = Collections.newSetFromMap(new ConcurrentHashMap<>());

    private ConsensusProtocol consensusProtocol;
    private ServiceRegistryStateMachine stateMachine;
    private LoadBalance loadBalance;

    public ConsensusServiceRegistry() {
        // 延迟初始化，由 init 方法完成
    }

    /**
     * 初始化（由外部调用）
     */
    public void init(ConsensusProtocol consensusProtocol,
                     ServiceRegistryStateMachine stateMachine,
                     LoadBalance loadBalance) {
        this.consensusProtocol = consensusProtocol;
        this.stateMachine = stateMachine;
        this.loadBalance = loadBalance;
    }

    @Override
    public void register(String rpcServiceName, InetSocketAddress inetSocketAddress) {
        ensureInitialized();

        String address = inetSocketAddress.getHostString() + ":" + inetSocketAddress.getPort();
        byte[] command = ServiceRegistryStateMachine.buildRegisterCommand(rpcServiceName, address);

        try {
            var result = consensusProtocol.submit(command)
                    .orTimeout(5, TimeUnit.SECONDS)
                    .join();
            if (result.isSuccess()) {
                localRegistrations.add(rpcServiceName + "@" + address);
                log.info("Service registered via consensus: {} -> {}", rpcServiceName, address);
            } else {
                log.error("Failed to register service via consensus: {}", result.getErrorMessage());
            }
        } catch (CompletionException e) {
            log.error("Error registering service via consensus: {}", e.getMessage());
        }
    }

    @Override
    public InetSocketAddress lookupService(RpcRequest request, String clientAddress) {
        ensureInitialized();

        String rpcServiceName = request.getFullyExposeName();
        List<String> addresses = stateMachine.lookup(rpcServiceName);

        if (addresses == null || addresses.isEmpty()) {
            log.error("No service found for: {}", rpcServiceName);
            return null;
        }

        // 如果只有一个地址，直接返回
        if (addresses.size() == 1) {
            return parseAddress(addresses.getFirst());
        }

        // 使用负载均衡选择
        if (loadBalance != null) {
            String selected = loadBalance.selectServiceAddress(addresses, request, clientAddress);
            return parseAddress(selected);
        }

        // 默认返回第一个
        return parseAddress(addresses.getFirst());
    }

    @Override
    public void clearRegistry() {
        ensureInitialized();
        for (String registration : localRegistrations) {
            int split = registration.lastIndexOf('@');
            if (split <= 0) {
                continue;
            }
            String rpcServiceName = registration.substring(0, split);
            String address = registration.substring(split + 1);
            byte[] command = ServiceRegistryStateMachine.buildDeregisterCommand(rpcServiceName, address);
            try {
                var result = consensusProtocol.submit(command)
                        .orTimeout(5, TimeUnit.SECONDS)
                        .join();
                if (result.isSuccess()) {
                    log.info("Service deregistered via consensus: {} -> {}", rpcServiceName, address);
                } else {
                    log.error("Failed to deregister service via consensus: {}", result.getErrorMessage());
                }
            } catch (CompletionException e) {
                log.error("Error deregistering service via consensus: {}", e.getMessage());
            }
        }
        localRegistrations.clear();
    }

    private void ensureInitialized() {
        if (consensusProtocol != null && stateMachine != null && loadBalance != null) {
            return;
        }
        consensusBootstrap.start();
        this.consensusProtocol = consensusBootstrap.getConsensusProtocol();
        this.stateMachine = consensusBootstrap.getServiceRegistryStateMachine();
        this.loadBalance = consensusBootstrap.getLoadBalance();
    }

    private InetSocketAddress parseAddress(String address) {
        String[] parts = address.split(":");
        if (parts.length == 2) {
            return new InetSocketAddress(parts[0], Integer.parseInt(parts[1]));
        }
        return null;
    }
}
