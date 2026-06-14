package lilac.rpcframework.consensus.transport;

/**
 * 共识消息处理器
 * 传输层收到消息后回调此接口，由共识协议实现类负责处理
 */
public interface ConsensusMessageHandler {

    /**
     * 处理收到的共识消息
     * @param message 共识消息对象
     * @return 响应消息对象
     */
    Object handleMessage(Object message);
}
