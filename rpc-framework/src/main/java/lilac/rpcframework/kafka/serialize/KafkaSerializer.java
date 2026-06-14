package lilac.rpcframework.kafka.serialize;

import com.fasterxml.jackson.databind.ObjectMapper;
import lilac.rpcframework.remote.dto.RpcRequest;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Serializer;

@Slf4j
public class KafkaSerializer implements Serializer<RpcRequest> {

    private final ObjectMapper mapper = new ObjectMapper();

    @Override
    public byte[] serialize(String topic, RpcRequest rpcRequest) {
        if (rpcRequest == null) {
            return null;
        }
        try {
            return mapper.writeValueAsBytes(rpcRequest);
        } catch (Exception e) {
            log.error("serialize rpc request error: {}", e.getMessage());
            return null;
        }
    }
}
