package lilac.rpcframework.consensus.statemachine;

import lilac.rpcframework.consensus.LogEntry;
import lilac.rpcframework.remote.dto.RpcRequest;
import lilac.rpcframework.remote.handler.RpcRequestHandler;
import lombok.extern.slf4j.Slf4j;

/**
 * RPC 请求日志状态机
 * 通过共识协议复制 RPC 请求，确保所有节点执行一致的请求序列
 * 适用于集群模式下 Leader 接收请求后复制到 Followers
 */
@Slf4j
public class RpcRequestLogStateMachine implements ConsensusStateMachine {

    /** RPC 请求处理器 */
    private RpcRequestHandler requestHandler;

    public RpcRequestLogStateMachine() {
        // 延迟初始化，避免循环依赖
    }

    /**
     * 设置 RPC 请求处理器
     */
    public void setRequestHandler(RpcRequestHandler requestHandler) {
        this.requestHandler = requestHandler;
    }

    @Override
    public void apply(LogEntry entry) {
        if (entry.getData() == null) return;
        if (requestHandler == null) {
            log.warn("RpcRequestHandler not set, skipping apply");
            return;
        }

        // 注意：实际应用中需要反序列化 RpcRequest
        // 这里作为框架骨架，预留扩展点
        log.debug("RpcRequestLogStateMachine: applying entry at index={}", entry.getIndex());
    }

    @Override
    public byte[] takeSnapshot() {
        // RPC 请求日志无需快照
        return new byte[0];
    }

    @Override
    public void restoreSnapshot(byte[] snapshot) {
        // 无需恢复
    }

    @Override
    public <T> T query(Query<T> query) {
        // RPC 请求日志不支持查询
        return null;
    }
}