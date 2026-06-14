package lilac.rpcframework.consensus.store;

import lilac.rpcframework.consensus.LogEntry;
import lilac.rpcframework.extension.SPI;

import java.util.List;

/**
 * 共识日志存储抽象接口
 * 可插拔实现：内存存储、文件存储等
 */
@SPI
public interface ConsensusLogStore {

    /**
     * 追加一条日志条目
     * @param entry 日志条目
     */
    void append(LogEntry entry);

    /**
     * 根据索引获取日志条目
     * @param index 日志索引
     * @return 日志条目，不存在返回null
     */
    LogEntry get(long index);

    /**
     * 获取最后一条日志的索引
     * @return 最后一条日志索引，空日志返回0
     */
    long getLastIndex();

    /**
     * 获取最后一条日志的任期
     * @return 最后一条日志任期，空日志返回0
     */
    long getLastTerm();

    /**
     * 截断从指定索引开始的前缀日志
     * @param fromIndex 起始索引
     */
    void truncatePrefix(long fromIndex);

    /**
     * 截断从指定索引开始的后缀日志
     * @param fromIndex 起始索引
     */
    void truncateSuffix(long fromIndex);

    /**
     * 获取指定范围的日志条目
     * @param fromIndex 起始索引（包含）
     * @param toIndex 结束索引（包含）
     * @return 日志条目列表
     */
    List<LogEntry> getRange(long fromIndex, long toIndex);

    /**
     * 获取已提交的日志索引
     * @return 已提交索引
     */
    long getCommitIndex();

    /**
     * 推进已提交索引
     * @param commitIndex 新的提交索引
     */
    void setCommitIndex(long commitIndex);
}
