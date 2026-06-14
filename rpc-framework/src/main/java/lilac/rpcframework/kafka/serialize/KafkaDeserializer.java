package lilac.rpcframework.kafka.serialize;

import com.fasterxml.jackson.databind.ObjectMapper;
import lilac.rpcframework.remote.dto.RpcRequest;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Deserializer;

@Slf4j
public class KafkaDeserializer implements Deserializer<RpcRequest> {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public RpcRequest deserialize(String topic, byte[] bytes) {
        if (bytes == null || bytes.length == 0) {
            return null;
        }
        try {
            return objectMapper.readValue(bytes, RpcRequest.class);
        }  catch (Exception e) {
            log.error("deserialize rpc request error: {}", e.getMessage());
            return null;
        }
    }
}
