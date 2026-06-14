package lilac.rpcframework.kafka.consumer;


import lilac.rpcframework.kafka.serialize.KafkaDeserializer;
import lilac.rpcframework.remote.dto.RpcRequest;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.util.Collections;
import java.util.Properties;

public class KafkaConsumer {

    private final KafkaConsumer<String, RpcRequest> consumer;

    public KafkaConsumer(String bootstrapServers, String groupId, String topic) {
        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrapServers);
        props.put("group.id", groupId);
        props.put("key.deserializer", StringDeserializer.class.getName());
        props.put("value.deserializer", KafkaDeserializer.class.getName());

        this.consumer = new KafkaConsumer<>(props);
        this.consumer.subscribe(Collections.singletonList(topic));
    }

}
