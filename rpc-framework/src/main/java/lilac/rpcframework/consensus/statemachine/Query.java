package lilac.rpcframework.consensus.statemachine;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 状态机查询条件
 * @param <T> 查询结果类型
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class Query<T> {

    /** 查询类型标识 */
    private String queryType;

    /** 查询参数 */
    private byte[] parameter;

    /** 结果类型 */
    private Class<T> resultType;

    public static <T> Query<T> of(String queryType, byte[] parameter, Class<T> resultType) {
        return new Query<>(queryType, parameter, resultType);
    }
}
