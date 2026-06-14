package lilac.rpcframework.consensus.store;

import lilac.rpcframework.consensus.LogEntry;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * 基于内存的日志存储实现
 * 适用于测试和单机场景，重启后数据丢失
 */
@Slf4j
public class InMemoryLogStore implements ConsensusLogStore {

    /** 索引(从1开始) -> 日志条目 */
    private final ConcurrentMap<Long, LogEntry> logMap = new ConcurrentHashMap<>();

    /** 已提交索引 */
    private volatile long commitIndex = 0;

    /** 最后一条日志索引 */
    private volatile long lastIndex = 0;

    @Override
    public void append(LogEntry entry) {
        if (entry == null) {
            log.error("Cannot append null entry");
            return;
        }
        long index = entry.getIndex();
        logMap.put(index, entry);
        if (index > lastIndex) {
            lastIndex = index;
        }
        log.debug("Appended log entry at index={}, term={}", index, entry.getTerm());
    }

    @Override
    public LogEntry get(long index) {
        return logMap.get(index);
    }

    @Override
    public long getLastIndex() {
        return lastIndex;
    }

    @Override
    public long getLastTerm() {
        if (lastIndex == 0) {
            return 0;
        }
        LogEntry entry = logMap.get(lastIndex);
        return entry != null ? entry.getTerm() : 0;
    }

    @Override
    public void truncatePrefix(long fromIndex) {
        for (long i = 1; i < fromIndex; i++) {
            logMap.remove(i);
        }
        log.debug("Truncated log prefix before index={}", fromIndex);
    }

    @Override
    public void truncateSuffix(long fromIndex) {
        for (long i = fromIndex; i <= lastIndex; i++) {
            logMap.remove(i);
        }
        // 重新计算 lastIndex
        lastIndex = fromIndex - 1;
        // 如果 commitIndex 大于 lastIndex，需要回退
        if (commitIndex > lastIndex) {
            commitIndex = lastIndex;
        }
        log.debug("Truncated log suffix from index={}, new lastIndex={}", fromIndex, lastIndex);
    }

    @Override
    public List<LogEntry> getRange(long fromIndex, long toIndex) {
        List<LogEntry> result = new ArrayList<>();
        for (long i = fromIndex; i <= toIndex; i++) {
            LogEntry entry = logMap.get(i);
            if (entry != null) {
                result.add(entry);
            }
        }
        return result;
    }

    @Override
    public long getCommitIndex() {
        return commitIndex;
    }

    @Override
    public void setCommitIndex(long commitIndex) {
        if (commitIndex > this.commitIndex) {
            this.commitIndex = commitIndex;
            log.debug("Advanced commitIndex to {}", commitIndex);
        }
    }
}
