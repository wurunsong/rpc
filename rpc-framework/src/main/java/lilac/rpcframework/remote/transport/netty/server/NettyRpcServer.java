package lilac.rpcframework.remote.transport.netty.server;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.logging.LogLevel;
import io.netty.handler.logging.LoggingHandler;
import io.netty.handler.timeout.IdleStateHandler;
import jakarta.annotation.PreDestroy;
import lilac.rpcframework.cluster.ClusterAwareStarter;
import lilac.rpcframework.config.hook.ShutdownRegistryHook;
import lilac.rpcframework.config.yaml.LoadRpcFrameworkYamlConfig;
import lilac.rpcframework.config.yaml.field.TopYamlConfig;
import lilac.rpcframework.extension.ExtensionLoader;
import lilac.rpcframework.kafka.serialize.KafkaSerializer;
import lilac.rpcframework.provider.ServiceProvider;
import lilac.rpcframework.remote.dto.RpcRequest;
import lilac.rpcframework.remote.transport.netty.codec.RpcMessageDecoder;
import lilac.rpcframework.remote.transport.netty.codec.RpcMessageEncoder;
import lilac.rpcframework.remote.transport.netty.server.handler.NettyRpcServerHandler;
import lilac.rpcframework.utils.threadpool.ThreadPoolFactory;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.stereotype.Component;

import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;

@Component
@Slf4j
public class NettyRpcServer {

    private static final TopYamlConfig yamlConfig = LoadRpcFrameworkYamlConfig.loadFromYaml();
    private static final String RPC_SERVER_ADDRESS = yamlConfig.getLilacRpc().getServerAddress();
    private static final int RPC_SERVER_PORT = yamlConfig.getLilacRpc().getServerPort();
    private static final String registryType = yamlConfig.getLilacRpc().getRegistry().getType();
    private static final String codecType = yamlConfig.getLilacRpc().getCodec().getType();

    private final String kafkaBootstrapServerAddress = "127.0.0.1:9092";
    private final String kafkaTopic = "rpc-request";

    private final ServiceProvider serviceProvider = Objects.requireNonNull(
            ExtensionLoader.getExtensionLoader(ServiceProvider.class)).getExtension(registryType);



    private NioEventLoopGroup bossGroup;
    private NioEventLoopGroup workerGroup;
    private DefaultEventLoopGroup handlerGroup;
    private ExecutorService virtualThreadExecutor;

    private final ClusterAwareStarter clusterAwareStarter;
    private final boolean virtualThreadEnabled;

    public NettyRpcServer(ClusterAwareStarter clusterAwareStarter) {
        this.clusterAwareStarter = clusterAwareStarter;
        this.virtualThreadEnabled = yamlConfig.getLilacRpc().getVirtualThread() != null
                && yamlConfig.getLilacRpc().getVirtualThread().isEnabled();
    }
    /**
     * 启动服务
     */
    public void start() {
        // 创建 Kafka 生产者
        Properties props = new Properties();
        props.put("bootstrap.servers", kafkaBootstrapServerAddress);
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", KafkaSerializer.class.getName());
        KafkaProducer<String, RpcRequest> producer = new KafkaProducer<>(props);

        // clear registry
        ShutdownRegistryHook.getInstance().clearAll();

        // 如果启用了集群模式，启动共识集群
        if (clusterAwareStarter.isClusterModeEnabled()) {
            clusterAwareStarter.startCluster();
        }

        bossGroup = new NioEventLoopGroup(1);   // 处理连接请求
        workerGroup = new NioEventLoopGroup(Runtime.getRuntime().availableProcessors() / 2);    // 处理IO

        if (virtualThreadEnabled) {
            // 虚拟线程模式：业务方法在虚拟线程中执行
            virtualThreadExecutor = ThreadPoolFactory.createVirtualThreadExecutor("rpc-server-vt");
            handlerGroup = new DefaultEventLoopGroup(Runtime.getRuntime().availableProcessors() / 2);
            log.info("Virtual thread mode enabled for RPC server");
        } else {
            // 平台线程模式：传统线程池
            handlerGroup = new DefaultEventLoopGroup(
                    Runtime.getRuntime().availableProcessors() / 2,
                    ThreadPoolFactory.createThreadPool("server-handler-pool")
            );
        }

        try {

            ServerBootstrap serverBootstrap = new ServerBootstrap();
            serverBootstrap.group(bossGroup, workerGroup)
                    .channel(NioServerSocketChannel.class)
                    .childOption(ChannelOption.TCP_NODELAY, true)
                    .childOption(ChannelOption.SO_KEEPALIVE, true)
                    .option(ChannelOption.SO_BACKLOG, 1024)
                    .handler(new LoggingHandler(LogLevel.INFO))
                    .childHandler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        public void initChannel(SocketChannel ch) throws Exception {
                            ChannelPipeline pipeline = ch.pipeline();

                            pipeline.addLast(new IdleStateHandler(30, 0, 0, TimeUnit.SECONDS));
                            pipeline.addLast(new RpcMessageEncoder());
                            pipeline.addLast(new RpcMessageDecoder());
                            pipeline.addLast(handlerGroup, new NettyRpcServerHandler(producer, kafkaTopic, clusterAwareStarter, virtualThreadEnabled, virtualThreadExecutor));
                        }
                    });

            ChannelFuture future = serverBootstrap.bind(RPC_SERVER_ADDRESS, RPC_SERVER_PORT).sync();

            // TODO future.channel().closeFuture().sync();在关闭spring服务时会抛异常，去掉sync就不会了
            future.channel().closeFuture();
        } catch (Exception e) {
            log.error("server exception: {}", e.getMessage());
        }
    }

    @PreDestroy
    public void destroy() {
        // 只在非null时进行shutdown
        if (bossGroup != null) {
            bossGroup.shutdownGracefully();
        }
        if (workerGroup != null) {
            workerGroup.shutdownGracefully();
        }
        if (handlerGroup != null) {
            handlerGroup.shutdownGracefully();
        }
        if (virtualThreadExecutor != null) {
            virtualThreadExecutor.shutdown();
            try {
                virtualThreadExecutor.awaitTermination(60, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                log.error("Virtual thread executor shutdown error: {}", e.getMessage());
                virtualThreadExecutor.shutdownNow();
            }
        }
        log.info("Netty EventLoopGroups shutdown completed.");

        // 停止集群模式
        clusterAwareStarter.stopCluster();
    }
}
