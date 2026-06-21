package lilac.rpcframework.consensus.transport.netty;

import io.netty.bootstrap.Bootstrap;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.serialization.ClassResolvers;
import io.netty.handler.codec.serialization.ObjectDecoder;
import io.netty.handler.codec.serialization.ObjectEncoder;
import lilac.rpcframework.consensus.ConsensusConfig;
import lilac.rpcframework.consensus.transport.ConsensusMessageHandler;
import lilac.rpcframework.consensus.transport.ConsensusTransport;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import java.io.Serializable;
import java.net.InetSocketAddress;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 基于 Netty 的共识协议传输层。
 *
 * 每个节点监听自己的 consensusPort；节点间通过 requestId 匹配请求/响应。
 */
@Slf4j
public class NettyConsensusTransport implements ConsensusTransport {

    private static final int MAX_OBJECT_SIZE = 16 * 1024 * 1024;
    private static final long REQUEST_TIMEOUT_MS = 3000;

    private final Map<String, InetSocketAddress> nodeAddressMap = new ConcurrentHashMap<>();
    private final Map<String, Channel> channelMap = new ConcurrentHashMap<>();
    private final AtomicLong requestIdGenerator = new AtomicLong(0);
    private final Map<Long, CompletableFuture<?>> pendingRequests = new ConcurrentHashMap<>();

    private ConsensusConfig config;
    private ConsensusMessageHandler messageHandler;
    private volatile boolean started = false;

    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;
    private EventLoopGroup clientGroup;
    private Bootstrap clientBootstrap;
    private Channel serverChannel;

    @Override
    public synchronized void start(ConsensusConfig config, ConsensusMessageHandler handler) {
        if (started) {
            return;
        }
        this.config = config;
        this.messageHandler = handler;
        parseClusterMembers(config.getClusterMembers());

        bossGroup = new NioEventLoopGroup(1);
        workerGroup = new NioEventLoopGroup();
        clientGroup = new NioEventLoopGroup();

        clientBootstrap = new Bootstrap()
                .group(clientGroup)
                .channel(NioSocketChannel.class)
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, 3000)
                .handler(new ConsensusChannelInitializer());

        try {
            ServerBootstrap serverBootstrap = new ServerBootstrap();
            serverBootstrap.group(bossGroup, workerGroup)
                    .channel(NioServerSocketChannel.class)
                    .childOption(ChannelOption.TCP_NODELAY, true)
                    .childOption(ChannelOption.SO_KEEPALIVE, true)
                    .childHandler(new ConsensusChannelInitializer());

            serverChannel = serverBootstrap.bind(config.getHostAddress(), config.getConsensusPort()).sync().channel();
            started = true;
            log.info("NettyConsensusTransport started, selfId={}, listen={}:{}",
                    config.getSelfId(), config.getHostAddress(), config.getConsensusPort());
        } catch (Exception e) {
            shutdown();
            throw new IllegalStateException("Failed to start consensus transport", e);
        }
    }

    @Override
    public synchronized void shutdown() {
        started = false;
        for (CompletableFuture<?> future : pendingRequests.values()) {
            future.completeExceptionally(new IllegalStateException("Consensus transport shutdown"));
        }
        pendingRequests.clear();

        channelMap.values().forEach(Channel::close);
        channelMap.clear();

        if (serverChannel != null) {
            serverChannel.close();
        }
        if (bossGroup != null) {
            bossGroup.shutdownGracefully();
        }
        if (workerGroup != null) {
            workerGroup.shutdownGracefully();
        }
        if (clientGroup != null) {
            clientGroup.shutdownGracefully();
        }
        log.info("NettyConsensusTransport shutdown");
    }

    @Override
    @SuppressWarnings("unchecked")
    public <REQ, RESP> CompletableFuture<RESP> send(String targetNodeId, REQ request, Class<RESP> responseType) {
        if (!started) {
            return CompletableFuture.failedFuture(new IllegalStateException("Transport not started"));
        }

        if (config.getSelfId().equals(targetNodeId)) {
            return handleLocal(request, responseType);
        }

        InetSocketAddress address = nodeAddressMap.get(targetNodeId);
        if (address == null) {
            return CompletableFuture.failedFuture(new IllegalArgumentException("Unknown node: " + targetNodeId));
        }

        CompletableFuture<RESP> future = new CompletableFuture<>();
        long requestId = requestIdGenerator.incrementAndGet();
        pendingRequests.put(requestId, future);

        clientGroup.next().schedule(() -> {
            CompletableFuture<?> removed = pendingRequests.remove(requestId);
            if (removed != null) {
                removed.completeExceptionally(new TimeoutException("Consensus request timeout: " + requestId));
            }
        }, REQUEST_TIMEOUT_MS, TimeUnit.MILLISECONDS);

        try {
            Channel channel = getChannel(targetNodeId, address);
            ConsensusWireMessage message = ConsensusWireMessage.request(requestId, request);
            channel.writeAndFlush(message).addListener((ChannelFutureListener) writeFuture -> {
                if (!writeFuture.isSuccess()) {
                    pendingRequests.remove(requestId);
                    future.completeExceptionally(writeFuture.cause());
                }
            });
        } catch (Exception e) {
            pendingRequests.remove(requestId);
            future.completeExceptionally(e);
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
                send(nodeId, request, Object.class)
                        .exceptionally(ex -> {
                            log.debug("Broadcast consensus message to node={} failed: {}", nodeId, ex.getMessage());
                            return null;
                        });
            }
        }
    }

    @Override
    public String getNodeAddress(String nodeId) {
        InetSocketAddress address = nodeAddressMap.get(nodeId);
        return address != null ? address.getHostString() + ":" + address.getPort() : null;
    }

    @SuppressWarnings("unchecked")
    private <REQ, RESP> CompletableFuture<RESP> handleLocal(REQ request, Class<RESP> responseType) {
        try {
            Object response = messageHandler.handleMessage(request);
            if (response == null || responseType.isInstance(response) || responseType == Object.class) {
                return CompletableFuture.completedFuture((RESP) response);
            }
            return CompletableFuture.failedFuture(
                    new ClassCastException("Unexpected consensus response type: " + response.getClass().getName()));
        } catch (Exception e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    private Channel getChannel(String targetNodeId, InetSocketAddress address) throws InterruptedException {
        Channel channel = channelMap.get(targetNodeId);
        if (channel != null && channel.isActive()) {
            return channel;
        }

        Channel newChannel = clientBootstrap.connect(address).sync().channel();
        channelMap.put(targetNodeId, newChannel);
        return newChannel;
    }

    /**
     * 解析集群成员配置，构建 nodeId -> consensus address 映射。
     * 配置格式: node1:host:consensusPort[:rpcPort],node2:host:consensusPort[:rpcPort],...
     */
    private void parseClusterMembers(String clusterMembers) {
        nodeAddressMap.clear();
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

    private class ConsensusChannelInitializer extends ChannelInitializer<SocketChannel> {
        @Override
        protected void initChannel(SocketChannel ch) {
            ch.pipeline().addLast(new ObjectEncoder());
            ch.pipeline().addLast(new ObjectDecoder(MAX_OBJECT_SIZE, ClassResolvers.cacheDisabled(null)));
            ch.pipeline().addLast(new ConsensusChannelHandler());
        }
    }

    private class ConsensusChannelHandler extends SimpleChannelInboundHandler<ConsensusWireMessage> {
        @Override
        protected void channelRead0(ChannelHandlerContext ctx, ConsensusWireMessage message) {
            if (message.isResponse()) {
                completePending(message);
                return;
            }

            ConsensusWireMessage response;
            try {
                Object result = messageHandler.handleMessage(message.getPayload());
                response = ConsensusWireMessage.response(message.getRequestId(), result, null);
            } catch (Exception e) {
                response = ConsensusWireMessage.response(message.getRequestId(), null, e.getMessage());
            }
            ctx.writeAndFlush(response);
        }

        @SuppressWarnings({"rawtypes", "unchecked"})
        private void completePending(ConsensusWireMessage message) {
            CompletableFuture future = pendingRequests.remove(message.getRequestId());
            if (future == null) {
                return;
            }
            if (message.getErrorMessage() != null) {
                future.completeExceptionally(new IllegalStateException(message.getErrorMessage()));
            } else {
                future.complete(message.getPayload());
            }
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            log.debug("Consensus channel error: {}", cause.getMessage());
            ctx.close();
        }
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    private static class ConsensusWireMessage implements Serializable {
        private static final long serialVersionUID = 1L;

        private long requestId;
        private boolean response;
        private Object payload;
        private String errorMessage;

        static ConsensusWireMessage request(long requestId, Object payload) {
            return new ConsensusWireMessage(requestId, false, payload, null);
        }

        static ConsensusWireMessage response(long requestId, Object payload, String errorMessage) {
            return new ConsensusWireMessage(requestId, true, payload, errorMessage);
        }
    }
}
