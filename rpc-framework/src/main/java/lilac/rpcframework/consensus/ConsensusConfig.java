package lilac.rpcframework.consensus;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 共识层配置
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ConsensusConfig {

    /** 共识协议类型：raft / paxos */
    private String protocol;

    /** 当前节点ID */
    private String selfId;

    /** 集群成员列表，格式: node1:host:consensusPort, node2:host:consensusPort, ... */
    private String clusterMembers;

    /** 选举超时时间（毫秒） */
    @Builder.Default
    private long electionTimeoutMs = 3000;

    /** 心跳间隔时间（毫秒） */
    @Builder.Default
    private long heartbeatIntervalMs = 500;

    /** 日志存储类型：memory / file */
    @Builder.Default
    private String logStoreType = "memory";

    /** 传输层类型：netty */
    @Builder.Default
    private String transportType = "netty";

    /** 共识协议通信端口 */
    private int consensusPort;

    /** RPC 服务端口 */
    private int rpcPort;

    /** 本机地址 */
    private String hostAddress;
}
