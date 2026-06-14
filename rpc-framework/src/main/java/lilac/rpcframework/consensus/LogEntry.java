package lilac.rpcframework.consensus;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 共识日志条目
 * 所有通过共识协议复制的数据都以 LogEntry 形式存储
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class LogEntry {

    /** 日志索引（从1开始递增） */
    private long index;

    /** 任期号（Raft）或 轮次号（Paxos） */
    private long term;

    /** 日志条目类型 */
    private EntryType type;

    /** 业务数据 */
    private byte[] data;

    /**
     * 日志条目类型枚举
     */
    public enum EntryType {
        /** 普通业务命令 */
        COMMAND,
        /** 配置变更命令 */
        CONFIGURATION
    }
}
