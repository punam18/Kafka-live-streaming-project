package com.example;

import com.example.entity.WikimediaData;
import com.example.repository.WikimediaDataRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class KafkaConsumerDatabase {
    public static final Logger logger = LoggerFactory.getLogger(KafkaConsumerDatabase.class);
    private WikimediaDataRepository wikimediaDataRepository;

    public KafkaConsumerDatabase(WikimediaDataRepository wikimediaDataRepository) {
        this.wikimediaDataRepository = wikimediaDataRepository;
    }

    @KafkaListener(
            topics ="wikimedia_recentchange",
            groupId = "myGroup"
    )
    public void consume(String eventMessage){
        logger.info(String.format("Event message recieved -> %s",eventMessage));

        WikimediaData wikimediaData = new WikimediaData();
        wikimediaData.setWikiEventData(eventMessage);
        wikimediaDataRepository.save(wikimediaData);

    }
}
