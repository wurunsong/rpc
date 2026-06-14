package lilac.rpcframework.consensus.paxos;

/**
 * 单个 Paxos 实例管理
 * 每个 Paxos 实例对应一个日志槽位，决定该位置的值
 */
public class PaxosInstance {

    /** 实例ID（对应日志索引） */
    private final long instanceId;

    /** 是否已选定值 */
    private volatile boolean chosen;

    /** 选定的值 */
    private byte[] chosenValue;

    /** 选定的提案编号 */
    private long chosenProposalNumber;

    public PaxosInstance(long instanceId) {
        this.instanceId = instanceId;
        this.chosen = false;
    }

    /**
     * 标记此实例的值已被选定
     */
    public synchronized void markChosen(long proposalNumber, byte[] value) {
        if (chosen) return;
        this.chosen = true;
        this.chosenProposalNumber = proposalNumber;
        this.chosenValue = value;
    }

    public boolean isChosen() { return chosen; }
    public byte[] getChosenValue() { return chosenValue; }
    public long getInstanceId() { return instanceId; }
    public long getChosenProposalNumber() { return chosenProposalNumber; }
}
