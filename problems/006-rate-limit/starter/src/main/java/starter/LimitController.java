package starter;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/**
 * 호출 한도 문제의 출발용 서버.
 *
 * 한 번에 한 요청씩 보내면 설계서대로 동작한다. 같은 클라이언트의 호출이 동시에 오면 규칙을 어긴다.
 * 어디가 어떻게 어긋나는지는 채점 결과가 알려 준다.
 */
@RestController
class LimitController {

    private final JdbcClient jdbc;

    LimitController(JdbcClient jdbc, Schema schema) {
        this.jdbc = jdbc;
    }

    record LimitRequest(int perSecond, int burst) {}

    record CallRequest(String clientId) {}

    record CallResponse(String result) {}

    /** 통의 상태. refilledAt 은 마지막으로 토큰을 채운 시각(마이크로초)이다. */
    record Bucket(int perSecond, int burst, double tokens, long refilledAt) {}

    @GetMapping("/health")
    String health() {
        return "ok";
    }

    @PutMapping("/clients/{clientId}")
    ResponseEntity<Void> register(@PathVariable String clientId, @RequestBody LimitRequest request) {
        // 처음에는 통이 가득 차 있다.
        jdbc.sql("""
                insert into clients (id, per_second, burst, tokens, refilled_at)
                values (:id, :perSecond, :burst, :burst, :now)""")
                .param("id", clientId)
                .param("perSecond", request.perSecond())
                .param("burst", request.burst())
                .param("now", nowMicros())
                .update();
        return ResponseEntity.noContent().build();
    }

    @PostMapping("/calls")
    ResponseEntity<CallResponse> call(@RequestBody CallRequest request) {
        Bucket bucket = jdbc.sql("select per_second, burst, tokens, refilled_at from clients where id = :id")
                .param("id", request.clientId())
                .query(Bucket.class)
                .optional()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));

        // 마지막으로 채운 뒤 흐른 시간만큼 토큰을 채우고, 있으면 하나 쓴다.
        long now = nowMicros();
        double elapsed = Math.max(0, now - bucket.refilledAt()) / 1_000_000.0;
        double tokens = Math.min(bucket.burst(), bucket.tokens() + bucket.perSecond() * elapsed);
        boolean allowed = tokens >= 1;
        if (allowed) {
            tokens -= 1;
        }
        jdbc.sql("update clients set tokens = :tokens, refilled_at = :now where id = :id")
                .param("tokens", tokens)
                .param("now", now)
                .param("id", request.clientId())
                .update();

        if (allowed) {
            return ResponseEntity.ok(new CallResponse("ALLOWED"));
        }
        return ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS).body(new CallResponse("LIMITED"));
    }

    private static long nowMicros() {
        return ChronoUnit.MICROS.between(Instant.EPOCH, Instant.now());
    }
}
