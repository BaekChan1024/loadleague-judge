package starter;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/** 주문 이벤트를 받는 쪽에 보낸다. */
@Component
class EventSender {

    private static final Logger log = LoggerFactory.getLogger(EventSender.class);

    private final HttpClient client = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(1))
            .build();
    private final URI eventsUri;

    EventSender(@Value("${receiver.url}") String receiverUrl) {
        this.eventsUri = URI.create(receiverUrl + "/events");
    }

    void send(String orderId, int seq, String type, long amount) {
        String body = """
                {"eventId":"%s","orderId":"%s","seq":%d,"type":"%s","amount":%d}"""
                .formatted(UUID.randomUUID(), orderId, seq, type, amount);
        HttpRequest request = HttpRequest.newBuilder(eventsUri)
                .timeout(Duration.ofSeconds(1))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        try {
            HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() != 200) {
                log.warn("이벤트를 보내지 못했다: {} seq {} 상태 {}", orderId, seq, response.statusCode());
            }
        } catch (Exception e) {
            log.warn("이벤트를 보내지 못했다: {} seq {} {}", orderId, seq, e.toString());
        }
    }
}
