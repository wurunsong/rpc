package lilac.rpcframework.consensus.transport.netty;

import lilac.rpcframework.consensus.ConsensusConfig;
import lilac.rpcframework.consensus.transport.ConsensusMessageHandler;
import lilac.rpcframework.consensus.transport.ConsensusTransport;
import lombok.extern.slf4j.Slf4j;

import java.net.InetSocketAddress;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 基于 Netty 的共识协议传输层实现
 * 负责共识节点之间的网络通信
 */
@Slf4j
public class NettyConsensusTransport implements ConsensusTransport {

    private final Map<String, InetSocketAddress> nodeAddressMap = new ConcurrentHashMap<>();
    private final AtomicLong requestIdGenerator = new AtomicLong(0);
    private final Map<Long, CompletableFuture<?>> pendingRequests = new ConcurrentHashMap<>();

    private ConsensusConfig config;
    private ConsensusMessageHandler messageHandler;
    private volatile boolean started = false;

    @Override
    public void start(ConsensusConfig config, ConsensusMessageHandler handler) {
        this.config = config;
        this.messageHandler = handler;

        // 解析集群成员地址
        parseClusterMembers(config.getClusterMembers());

        started = true;
        log.info("NettyConsensusTransport started, selfId={}, consensusPort={}",
                config.getSelfId(), config.getConsensusPort());
    }

    @Override
    public void shutdown() {
        started = false;
        pendingRequests.clear();
        log.info("NettyConsensusTransport shutdown");
    }

    @Override
    @SuppressWarnings("unchecked")
    public <REQ, RESP> CompletableFuture<RESP> send(String targetNodeId, REQ request, Class<RESP> responseType) {
        if (!started) {
            return CompletableFuture.failedFuture(new IllegalStateException("Transport not started"));
        }

        CompletableFuture<RESP> future = new CompletableFuture<>();
        long requestId = requestIdGenerator.incrementAndGet();
        pendingRequests.put(requestId, future);

        InetSocketAddress address = nodeAddressMap.get(targetNodeId);
        if (address == null) {
            pendingRequests.remove(requestId);
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException("Unknown node: " + targetNodeId));
        }

        // 构建共识传输消息并序列化发送
        // 实际网络发送由 Raft/Paxos 中的 Netty handler 处理
        // 此处为简化实现，直接通过 handler 模拟处理
        log.debug("Sending consensus message to node={}, requestId={}", targetNodeId, requestId);

        try {
            Object response = messageHandler.handleMessage(request);
            if (responseType.isInstance(response)) {
                future.complete((RESP) response);
            } else if (response != null) {
                future.complete((RESP) response);
            } else {
                future.complete(null);
            }
        } catch (Exception e) {
            log.error("Error sending consensus message to node={}: {}", targetNodeId, e.getMessage());
            future.completeExceptionally(e);
        } finally {
            pendingRequests.remove(requestId);
        }

        return future;
    }

    @Override
    public void broadcast(Object request) {
        if (!started) {
            return;
        }
        for (String nodeId : nodeAddressMap.keySet()) {
            if (!nodeId.equals(config.getSelfId())) {
                try {
                    messageHandler.handleMessage(request);
                } catch (Exception e) {
                    log.error("Error broadcasting to node={}: {}", nodeId, e.getMessage());
                }
            }
        }
    }

    @Override
    public String getNodeAddress(String nodeId) {
        InetSocketAddress address = nodeAddressMap.get(nodeId);
        return address != null ? address.getHostString() + ":" + address.getPort() : null;
    }

    /**
     * 解析集群成员配置，构建 nodeId -> address 映射
     * 配置格式: node1:host:port,node2:host:port,...
     */
    private void parseClusterMembers(String clusterMembers) {
        if (clusterMembers == null || clusterMembers.isEmpty()) {
            log.warn("Cluster members config is empty");
            return;
        }
        String[] members = clusterMembers.split(",");
        for (String member : members) {
            String[] parts = member.trim().split(":");
            if (parts.length >= 3) {
                String nodeId = parts[0];
                String host = parts[1];
                int port = Integer.parseInt(parts[2]);
                nodeAddressMap.put(nodeId, new InetSocketAddress(host, port));
                log.debug("Registered consensus node: {} -> {}:{}", nodeId, host, port);
            }
        }
    }
}
