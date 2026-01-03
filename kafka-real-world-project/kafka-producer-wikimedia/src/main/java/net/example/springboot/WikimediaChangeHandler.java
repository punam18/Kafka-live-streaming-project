package net.example.springboot;

import com.launchdarkly.eventsource.EventHandler;
import com.launchdarkly.eventsource.MessageEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;


public class WikimediaChangeHandler implements EventHandler  {
    private static final Logger logger = LoggerFactory.getLogger(WikimediaChangeHandler.class);
 private KafkaTemplate<String,String> kafkaTemplate;
 private String topic;

    public WikimediaChangeHandler(KafkaTemplate<String, String> kafkaTemplate, String topic) {
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
    }

    @Override
    public void onOpen() throws Exception {
        logger.info("✅ EventSource connection opened");
    }

    @Override
    public void onClosed() throws Exception {
        logger.info("❌ EventSource connection closed");
    }

    @Override
    public void onMessage(String s, MessageEvent messageEvent) throws Exception {
//    logger.info(String.format("event data -> %s"),messageEvent.getData());
//    kafkaTemplate.send(topic, messageEvent.getData());
        String data = messageEvent.getData();
        logger.info("event data -> {}", data);

        // Send to Kafka with confirmation
        kafkaTemplate.send(topic, data)
                .whenComplete((metadata, ex) -> {
                    if (ex != null) {
                        logger.error("❌ Failed to send to Kafka", ex);
                    } else {
                        logger.info("✅ Sent to Kafka topic={} partition={} offset={}",
                                metadata.getRecordMetadata().topic(), metadata.getRecordMetadata().partition(), metadata.getRecordMetadata().offset());
                    }
                });

    }

    @Override
    public void onComment(String s) throws Exception {

    }

    @Override
    public void onError(Throwable throwable) {
        logger.error("❌ EventSource error", throwable);

    }
}
