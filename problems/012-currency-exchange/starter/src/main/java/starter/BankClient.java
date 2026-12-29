package starter;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/**
 * 원화 계좌 서비스와 외화 계좌 서비스에 요청을 보내고, 답의 status 를 돌려준다.
 * 1초 안에 답이 없거나 상태 200 이 아니면 예외가 난다.
 */
@Component
class BankClient {

    private final HttpClient http = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(1))
            .build();
    private final JsonMapper json;
    private final String krwUrl;
    private final String usdUrl;

    BankClient(JsonMapper json, @Value("${bank.krw-url}") String krwUrl, @Value("${bank.usd-url}") String usdUrl) {
        this.json = json;
        this.krwUrl = krwUrl;
        this.usdUrl = usdUrl;
    }

    record Transfer(String exchangeId, String userId, long amount) {}

    record Reply(String status) {}

    /** 원화 계좌에서 돈을 뺀다. */
    String withdraw(String exchangeId, String userId, long krw) throws Exception {
        return post(krwUrl + "/withdrawals", json.writeValueAsString(new Transfer(exchangeId, userId, krw)));
    }

    /** 뺐던 원화를 돌려준다. */
    String cancelWithdrawal(String exchangeId) throws Exception {
        return post(krwUrl + "/withdrawals/" + exchangeId + "/cancel", "");
    }

    /** 외화 계좌에 달러를 넣는다. */
    String deposit(String exchangeId, String userId, long usdCents) throws Exception {
        return post(usdUrl + "/deposits", json.writeValueAsString(new Transfer(exchangeId, userId, usdCents)));
    }

    private String post(String url, String body) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(1))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) {
            throw new IOException("상태 " + response.statusCode());
        }
        return json.readValue(response.body(), Reply.class).status();
    }
}
