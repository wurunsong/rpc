package lilac.rpcframework.consensus;

import lilac.rpcframework.extension.SPI;

import java.util.concurrent.CompletableFuture;

/**
 * 分布式共识协议顶层抽象接口
 * 支持 Raft / Paxos 等多种共识算法的插拔切换
 */
@SPI
public interface ConsensusProtocol {

    /**
     * 初始化共识节点
     * @param config 共识层配置
     */
    void init(ConsensusConfig config);

    /**
     * 关闭共识节点，释放资源
     */
    void shutdown();

    /**
     * 提交命令到共识集群
     * 命令将经过共识协议复制到多数节点后提交到状态机
     * @param command 业务命令的字节表示
     * @return 提交结果的Future
     */
    CompletableFuture<ConsensusResult> submit(byte[] command);

    /**
     * 注册已提交条目的监听器
     * 当日志条目被共识协议提交后，会通知所有监听器
     * @param listener 提交监听器
     */
    void addCommitListener(CommitListener listener);

    /**
     * 当前节点是否是Leader
     * @return true 如果当前节点是Leader
     */
    boolean isLeader();

    /**
     * 获取当前Leader的节点ID
     * @return Leader节点ID，若无Leader则返回null
     */
    String getLeaderId();

    /**
     * 获取当前节点ID
     * @return 当前节点ID
     */
    String getCurrentNodeId();

    /**
     * 获取集群元数据
     * @return 集群元数据
     */
    ClusterMetadata getClusterMetadata();
}
