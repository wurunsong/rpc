package lilac.rpcframework.remote.transport.netty.server.handler;

import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.handler.timeout.IdleState;
import io.netty.handler.timeout.IdleStateEvent;
import io.netty.util.ReferenceCountUtil;
import lilac.rpcframework.cluster.ClusterAwareStarter;
import lilac.rpcframework.config.yaml.LoadRpcFrameworkYamlConfig;
import lilac.rpcframework.config.yaml.field.TopYamlConfig;
import lilac.rpcframework.enums.CompressType;
import lilac.rpcframework.enums.SerializationType;
import lilac.rpcframework.factory.SingletonFactory;
import lilac.rpcframework.remote.dto.RpcMessage;
import lilac.rpcframework.remote.dto.RpcRequest;
import lilac.rpcframework.remote.dto.RpcResponse;
import lilac.rpcframework.remote.handler.RpcRequestHandler;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.KafkaProducer;

import static lilac.rpcframework.remote.constant.RpcConstant.*;

@Slf4j
public class NettyRpcServerHandler extends ChannelInboundHandlerAdapter {

    private final RpcRequestHandler requestHandler;
    private int idleCounter = 0;

    private static final TopYamlConfig yamlConfig = LoadRpcFrameworkYamlConfig.loadFromYaml();
    private static final int MAX_IDLE_TIMES = yamlConfig.getLilacRpc().getMaxIdleTime();
    private static final String codecType = yamlConfig.getLilacRpc().getCodec().getType();
    private static final String compressType = yamlConfig.getLilacRpc().getCompress().getType();
    private static final String serverAddress = yamlConfig.getLilacRpc().getServerAddress() +
            ":" + yamlConfig.getLilacRpc().getServerPort();

    private final KafkaProducer<String, RpcRequest> producer;
    private final String kafkaTopic;
    private final ClusterAwareStarter clusterAwareStarter;

    public NettyRpcServerHandler(KafkaProducer<String, RpcRequest> producer, String kafkaTopic) {
        this(producer, kafkaTopic, null);
    }

    public NettyRpcServerHandler(KafkaProducer<String, RpcRequest> producer, String kafkaTopic, ClusterAwareStarter clusterAwareStarter) {
        this.requestHandler = SingletonFactory.getInstance(RpcRequestHandler.class);
        this.producer = producer;
        this.kafkaTopic = kafkaTopic;
        this.clusterAwareStarter = clusterAwareStarter;
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
        log.debug("receive rpc message from client {}", ctx.channel().remoteAddress());
        try {
            if (msg instanceof RpcMessage) {
                byte messageType = ((RpcMessage) msg).getMessageType();
                // response message
                RpcMessage rpcMessage = new RpcMessage();
                rpcMessage.setCodec(SerializationType.getCodeByType(codecType));
                rpcMessage.setCompress(CompressType.getCodeByName(compressType));

                if (messageType == HEARTBEAT_REQUEST_TYPE) {
                    rpcMessage.setMessageType(HEARTBEAT_RESPONSE_TYPE);
                    rpcMessage.setData(PONG);
                } else {
                    idleCounter = 0;
                    RpcRequest rpcRequest = (RpcRequest) ((RpcMessage) msg).getData();
                    // 将请求发送到 Kafka 队列
//                    ProducerRecord<String, RpcRequest> record = new ProducerRecord<>(kafkaTopic, rpcRequest);
//                    producer.send(record, (metadata, exception) -> {
//                        if (exception != null) {
//                            log.error("Error sending request to Kafka: {}", exception.getMessage());
//                        } else {
//                            log.info("Request sent to Kafka topic: {}", kafkaTopic);
//                        }
//                    });
//
//                    Consumer consumer = new Consumer("127.0.0.1:9092", "rpc-request");
//                    consumer.startConsuming();

                    Object handledResult = requestHandler.handle(rpcRequest);
                    rpcMessage.setMessageType(RESPONSE_TYPE);

                    // 集群模式下的 Leader/Follower 路由
                    if (clusterAwareStarter != null && clusterAwareStarter.isClusterModeEnabled()) {
                        if (!clusterAwareStarter.isLeader()) {
                            // Follower 收到请求，返回重定向响应
                            String leaderAddress = clusterAwareStarter.getLeaderRpcAddress();
                            log.info("Follower redirecting to leader: {}", leaderAddress);
                            // 将 leader 地址放入响应，客户端可据此重试
                        }
                        // Leader 正常处理
                    }

                    if (ctx.channel().isActive() && ctx.channel().isWritable()) {
                        RpcResponse<Object> success = RpcResponse.success(handledResult, rpcRequest.getRequestId(), serverAddress);
                        rpcMessage.setData(success);
                    } else {
                        RpcResponse<Object> fail = RpcResponse.fail(serverAddress);
                        rpcMessage.setData(fail);
                        log.error("Process request [{}] error!", rpcRequest.getRequestId());
                    }
                }
                ctx.writeAndFlush(rpcMessage).addListener(ChannelFutureListener.CLOSE_ON_FAILURE);
            }
        }  catch (Exception e) {
            log.error("Process request [{}] error, {} ", msg, e.getMessage());
        } finally {
            ReferenceCountUtil.release(msg);
        }
    }

    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
        if (evt instanceof IdleStateEvent) {
            IdleState state = ((IdleStateEvent) evt).state();
            if (state == IdleState.READER_IDLE) {
                idleCounter++;
                if (idleCounter > MAX_IDLE_TIMES) {
                    log.debug("idle check happen more than max times, so close the connection");
                    ctx.close();
                }
            }
        } else  {
            super.userEventTriggered(ctx, evt);
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) throws Exception {
        log.error("Process request [{}] error, {} ", ctx, cause.getMessage());
        ctx.close();
    }
}
