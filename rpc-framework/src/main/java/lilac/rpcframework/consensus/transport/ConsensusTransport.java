package lilac.rpcframework.consensus.transport;

import lilac.rpcframework.consensus.ConsensusConfig;
import lilac.rpcframework.extension.SPI;

import java.util.concurrent.CompletableFuture;

/**
 * 共识协议网络传输层抽象接口
 * 可插拔实现：基于 Netty 等
 */
@SPI
public interface ConsensusTransport {

    /**
     * 启动传输层，监听端口并与其他节点建立连接
     * @param config 共识层配置
     * @param handler 共识消息处理器
     */
    void start(ConsensusConfig config, ConsensusMessageHandler handler);

    /**
     * 关闭传输层，释放资源
     */
    void shutdown();

    /**
     * 向指定节点发送消息
     * @param targetNodeId 目标节点ID
     * @param request 请求消息
     * @param responseType 期望的响应类型
     * @return 响应的Future
     * @param <REQ> 请求类型
     * @param <RESP> 响应类型
     */
    <REQ, RESP> CompletableFuture<RESP> send(String targetNodeId, REQ request, Class<RESP> responseType);

    /**
     * 向所有其他节点广播消息
     * @param request 请求消息
     */
    void broadcast(Object request);

    /**
     * 获取指定节点的地址信息
     * @param nodeId 节点ID
     * @return 地址字符串 host:port，不存在返回null
     */
    String getNodeAddress(String nodeId);
}
