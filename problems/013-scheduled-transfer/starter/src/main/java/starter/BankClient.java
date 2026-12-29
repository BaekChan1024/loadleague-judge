package starter;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/** 은행에 이체를 보낸다. */
@Component
class BankClient {

    private final HttpClient http = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(1))
            .build();
    private final String url;

    BankClient(@Value("${bank.url}") String url) {
        this.url = url;
    }

    /** 이체를 보내고 응답의 상태 코드를 돌려준다. 2초 안에 답이 없으면 예외가 난다. */
    int send(Transfer transfer) throws Exception {
        String body = """
                {"transferId":"%s","from":"%s","to":"%s","amount":%d}"""
                .formatted(transfer.id(), transfer.fromAccount(), transfer.toAccount(), transfer.amount());
        HttpRequest request = HttpRequest.newBuilder(URI.create(url + "/sends"))
                .timeout(Duration.ofSeconds(2))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        return http.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
    }
}
