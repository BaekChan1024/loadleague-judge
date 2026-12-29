package starter;

import java.util.Map;
import java.util.concurrent.Callable;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

/**
 * 환전 문제의 출발용 서버.
 *
 * 요청을 받으면 그 자리에서 원화를 빼고 달러를 넣는다. 두 계좌 서비스가 정상이면 설계서대로 동작한다.
 * 두 서비스에 문제가 생기면 규칙을 어긴다. 어디가 어떻게 어긋나는지는 채점 결과가 알려 준다.
 */
@RestController
class ExchangeController {

    private final JdbcClient jdbc;
    private final BankClient bank;

    ExchangeController(JdbcClient jdbc, BankClient bank, Schema schema) {
        this.jdbc = jdbc;
        this.bank = bank;
    }

    record ExchangeRequest(String exchangeId, String userId, long krw, long usdCents) {}

    @GetMapping("/health")
    String health() {
        return "ok";
    }

    @PostMapping("/exchanges")
    ResponseEntity<Map<String, String>> accept(@RequestBody ExchangeRequest request) {
        jdbc.sql("insert into exchanges (id, user_id, krw, usd_cents, status) values (:id, :userId, :krw, :usdCents, 'PROCESSING')")
                .param("id", request.exchangeId())
                .param("userId", request.userId())
                .param("krw", request.krw())
                .param("usdCents", request.usdCents())
                .update();

        boolean done = exchange(request);
        jdbc.sql("update exchanges set status = :status where id = :id")
                .param("status", done ? "DONE" : "FAILED")
                .param("id", request.exchangeId())
                .update();
        return ResponseEntity.status(202).body(Map.of("result", "ACCEPTED"));
    }

    /** 원화를 빼고 달러를 넣는다. 달러를 넣지 못했으면 원화를 돌려준다. 둘 다 됐으면 참을 돌려준다. */
    private boolean exchange(ExchangeRequest request) {
        if (!answers("WITHDRAWN", () -> bank.withdraw(request.exchangeId(), request.userId(), request.krw()))) {
            return false;
        }
        if (answers("DEPOSITED", () -> bank.deposit(request.exchangeId(), request.userId(), request.usdCents()))) {
            return true;
        }
        answers("CANCELLED", () -> bank.cancelWithdrawal(request.exchangeId()));
        return false;
    }

    /** 계좌 서비스가 바라던 대로 답했는지다. 예외가 나면 거짓이다. */
    private boolean answers(String wanted, Callable<String> call) {
        try {
            return wanted.equals(call.call());
        } catch (Exception e) {
            return false;
        }
    }

    @GetMapping("/exchanges/{exchangeId}")
    ResponseEntity<Map<String, String>> status(@PathVariable String exchangeId) {
        return jdbc.sql("select status from exchanges where id = :id")
                .param("id", exchangeId)
                .query(String.class)
                .optional()
                .map(status -> ResponseEntity.ok(Map.of("status", status)))
                .orElse(ResponseEntity.notFound().build());
    }
}
