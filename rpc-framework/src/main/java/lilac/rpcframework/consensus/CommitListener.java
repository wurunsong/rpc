package lilac.rpcframework.consensus;

/**
 * 日志条目提交监听器
 * 当共识协议提交一条日志后，通知所有注册的监听器
 */
@FunctionalInterface
public interface CommitListener {

    /**
     * 当日志条目被提交后回调
     * @param entry 已提交的日志条目
     */
    void onCommit(LogEntry entry);
}
