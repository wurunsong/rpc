package lilac.rpcframework.config.yaml.field;

import lombok.Data;

import java.util.List;

/**
 * consensus 配置段对应的 YAML 映射类
 */
@Data
public class ConsensusYamlConfig {

    /** 共识协议类型：raft / paxos */
    private String protocol;

    /** 集群配置 */
    private ClusterConfig cluster;

    /** 日志存储类型：memory / file */
    private String logStore;

    /** 传输层类型：netty */
    private String transport;

    /** 选举超时时间（毫秒） */
    private Long electionTimeoutMs;

    /** 心跳间隔时间（毫秒） */
    private Long heartbeatIntervalMs;

    void initialize() {
        if (protocol == null || protocol.isEmpty()) {
            protocol = "raft";
        }
        if (logStore == null || logStore.isEmpty()) {
            logStore = "memory";
        }
        if (transport == null || transport.isEmpty()) {
            transport = "netty";
        }
        if (electionTimeoutMs == null) {
            electionTimeoutMs = 3000L;
        }
        if (heartbeatIntervalMs == null) {
            heartbeatIntervalMs = 500L;
        }
    }

    /**
     * 集群成员配置
     */
    @Data
    public static class ClusterConfig {

        /** 当前节点ID */
        private String selfId;

        /** 集群成员列表 */
        private List<MemberConfig> members;
    }

    /**
     * 单个成员配置
     */
    @Data
    public static class MemberConfig {

        /** 节点ID */
        private String id;

        /** 节点地址 */
        private String address;

        /** 共识协议通信端口 */
        private int consensusPort;

        /** RPC 服务端口 */
        private int rpcPort;
    }
}
