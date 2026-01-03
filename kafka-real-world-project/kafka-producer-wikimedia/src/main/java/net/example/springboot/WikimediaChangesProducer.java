package net.example.springboot;

import com.launchdarkly.eventsource.EventHandler;
import com.launchdarkly.eventsource.EventSource;
import jakarta.annotation.PostConstruct;
import okhttp3.Interceptor;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.net.URI;


@Service
public class WikimediaChangesProducer {
    private static final Logger logger = LoggerFactory.getLogger(WikimediaChangesProducer.class);

    private KafkaTemplate<String, String> kafkaTemplate;

    public WikimediaChangesProducer(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    //    public void sendMessage() throws InterruptedException {
//    String topic = "wikimedia_recentchange";
//        //to read real time stream datafrom wikimedia, we use event source
//        EventHandler eventHandler =new WikimediaChangeHandler(kafkaTemplate,topic);
//        String url = "https://stream.wikimedia.org/v2/stream/recentchange";
//        EventSource.Builder builder =new EventSource.Builder(eventHandler, URI.create(url));
//        EventSource eventSource = builder.build();
//        eventSource.start();
//        TimeUnit.MINUTES.sleep(10);
//}

    @PostConstruct
    public void startStream() {
        String url = "https://stream.wikimedia.org/v2/stream/recentchange";
        String topic = "wikimedia_recentchange";

        // EventHandler
        EventHandler handler = new WikimediaChangeHandler(kafkaTemplate, topic);

        // OkHttpClient with User-Agent header
        OkHttpClient client = new OkHttpClient.Builder()
                .addInterceptor(new Interceptor() {
                    @Override
                    public Response intercept(Chain chain) throws IOException {
                        Request original = chain.request();
                        Request requestWithUserAgent = original.newBuilder()
                                .header("User-Agent", "MyKafkaProducer/1.0 (myemail@example.com)")
                                .build();
                        return chain.proceed(requestWithUserAgent);
                    }
                })
                .build();

        // Build EventSource
        EventSource eventSource = new EventSource.Builder(handler, URI.create(url))
                .client(client)
                .build();

        // ✅ Start EventSource inside method
        logger.info("Starting Wikimedia EventSource...");
        eventSource.start();  // runs in background thread

        new Thread(() -> {
            try {
                Thread.sleep(Long.MAX_VALUE);
            } catch (InterruptedException e) {
                e.printStackTrace();
            }
        }).start();
    }


}
