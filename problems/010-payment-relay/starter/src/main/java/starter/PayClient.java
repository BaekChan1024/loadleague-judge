package starter;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/** 결제사 두 곳에 결제를 보낸다. */
@Component
class PayClient {

    private final HttpClient http = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(1))
            .build();
    private final String mainUrl;
    private final String backupUrl;

    PayClient(@Value("${pay.main-url}") String mainUrl, @Value("${pay.backup-url}") String backupUrl) {
        this.mainUrl = mainUrl;
        this.backupUrl = backupUrl;
    }

    /** 결제사에 결제를 보내고 응답의 상태 코드를 돌려준다. 제한 시간을 넘기면 예외가 난다. */
    int charge(String via, String paymentId, long amount, Duration timeout) throws Exception {
        String base = via.equals("main") ? mainUrl : backupUrl;
        String body = "{\"paymentId\":\"" + paymentId + "\",\"amount\":" + amount + "}";
        HttpRequest request = HttpRequest.newBuilder(URI.create(base + "/charges"))
                .timeout(timeout)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        return http.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
    }
}
