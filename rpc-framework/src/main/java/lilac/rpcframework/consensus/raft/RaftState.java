package lilac.rpcframework.consensus.raft;

/**
 * Raft 节点状态枚举
 */
public enum RaftState {

    /** 跟随者：被动接收 Leader 的日志复制和心跳 */
    FOLLOWER,

    /** 候选人：发起选举，争取成为 Leader */
    CANDIDATE,

    /** 领导者：处理客户端请求，复制日志到 Followers */
    LEADER
}
