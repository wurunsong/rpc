package lilac.rpcframework.consensus;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 共识提交结果
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class ConsensusResult {

    /** 是否提交成功 */
    private boolean success;

    /** 提交的日志索引 */
    private long index;

    /** 提交的任期/轮次 */
    private long term;

    /** 错误信息（失败时） */
    private String errorMessage;

    public static ConsensusResult success(long index, long term) {
        return new ConsensusResult(true, index, term, null);
    }

    public static ConsensusResult fail(String errorMessage) {
        return new ConsensusResult(false, -1, -1, errorMessage);
    }
}
