package lilac.rpcframework.kafka.consumer;


import jakarta.annotation.PreDestroy;
import lilac.rpcframework.factory.SingletonFactory;
import lilac.rpcframework.kafka.serialize.KafkaDeserializer;
import lilac.rpcframework.remote.dto.RpcRequest;
import lilac.rpcframework.remote.handler.RpcRequestHandler;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

@Slf4j
public class Consumer {

    private final KafkaConsumer<String, RpcRequest> consumer;
    private final RpcRequestHandler requestHandler;

    public Consumer(String bootstrapServers, String topic) {
        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrapServers);
        props.put("group.id", "group1");
        props.put("key.deserializer", StringDeserializer.class.getName());
        props.put("value.deserializer", KafkaDeserializer.class.getName());

        this.consumer = new KafkaConsumer<>(props);
        this.consumer.subscribe(Collections.singletonList(topic));
        this.requestHandler = SingletonFactory.getInstance(RpcRequestHandler.class);
    }

    public void startConsuming() {
        while (true) {
            ConsumerRecords<String, RpcRequest> records = consumer.poll(Duration.ofMillis(100));
            for (ConsumerRecord<String, RpcRequest> record : records) {
                log.info("I am in kafka consumer.");
                RpcRequest request = record.value();
                requestHandler.handle(request);
//                break;
            }
        }
    }

    @PreDestroy
    public void close() {
        consumer.close();
    }

}
