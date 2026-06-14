package lilac.rpcframework.consensus.statemachine;

import lilac.rpcframework.consensus.LogEntry;
import lilac.rpcframework.extension.SPI;

/**
 * 共识状态机抽象接口
 * 当共识协议提交日志后，将已提交的日志应用到状态机
 * 可插拔实现：服务注册状态机、RPC请求日志状态机等
 */
@SPI
public interface ConsensusStateMachine {

    /**
     * 应用已提交的日志条目到状态机
     * @param entry 已提交的日志条目
     */
    void apply(LogEntry entry);

    /**
     * 生成快照
     * @return 快照数据的字节表示
     */
    byte[] takeSnapshot();

    /**
     * 从快照恢复状态机
     * @param snapshot 快照数据
     */
    void restoreSnapshot(byte[] snapshot);

    /**
     * 查询状态机
     * @param query 查询条件
     * @return 查询结果
     * @param <T> 返回类型
     */
    <T> T query(Query<T> query);
}
