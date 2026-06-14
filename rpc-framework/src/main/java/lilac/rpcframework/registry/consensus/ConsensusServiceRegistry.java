package lilac.rpcframework.registry.consensus;

import lilac.rpcframework.consensus.ConsensusProtocol;
import lilac.rpcframework.consensus.ConsensusResult;
import lilac.rpcframework.consensus.statemachine.ServiceRegistryStateMachine;
import lilac.rpcframework.extension.ExtensionLoader;
import lilac.rpcframework.loadbalance.LoadBalance;
import lilac.rpcframework.registry.ServiceRegistry;
import lilac.rpcframework.remote.dto.RpcRequest;
import lombok.extern.slf4j.Slf4j;

import java.net.InetSocketAddress;
import java.util.List;
import java.util.Objects;

/**
 * 基于共识协议的服务注册中心
 * 替代 ZK/Nacos，通过 ConsensusProtocol 复制服务注册数据
 * 
 * 切换方式：在 YAML 中配置 registry.type=consensus
 */
@Slf4j
public class ConsensusServiceRegistry implements ServiceRegistry {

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
        if (consensusProtocol == null) {
            log.error("ConsensusServiceRegistry not initialized");
            return;
        }

        String address = inetSocketAddress.getHostString() + ":" + inetSocketAddress.getPort();
        byte[] command = ServiceRegistryStateMachine.buildRegisterCommand(rpcServiceName, address);

        consensusProtocol.submit(command)
                .thenAccept(result -> {
                    if (result.isSuccess()) {
                        log.info("Service registered via consensus: {} -> {}", rpcServiceName, address);
                    } else {
                        log.error("Failed to register service via consensus: {}", result.getErrorMessage());
                    }
                })
                .exceptionally(ex -> {
                    log.error("Error registering service via consensus: {}", ex.getMessage());
                    return null;
                });
    }

    @Override
    public InetSocketAddress lookupService(RpcRequest request, String clientAddress) {
        if (stateMachine == null) {
            log.error("ServiceRegistryStateMachine not initialized");
            return null;
        }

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
        // 清理注册表中的本机服务
        // 需要遍历所有注册的服务，提交 DEREGISTER 命令
        log.info("Clearing registry via consensus");
        // 具体实现需要知道本机注册了哪些服务
        // 简化实现：由 ShutdownRegistryHook 在关闭时处理
    }

    private InetSocketAddress parseAddress(String address) {
        String[] parts = address.split(":");
        if (parts.length == 2) {
            return new InetSocketAddress(parts[0], Integer.parseInt(parts[1]));
        }
        return null;
    }
}