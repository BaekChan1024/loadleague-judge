package starter;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/**
 * 결제 대행 문제의 출발용 서버.
 *
 * 결제사가 정상이면 설계서대로 동작한다. 결제사에 문제가 생기면 규칙을 어긴다.
 * 어디가 어떻게 어긋나는지는 채점 결과가 알려 준다.
 */
@RestController
class PaymentController {

    private final JdbcClient jdbc;
    private final PayClient pay;

    PaymentController(JdbcClient jdbc, PayClient pay, Schema schema) {
        this.jdbc = jdbc;
        this.pay = pay;
    }

    record PaymentRequest(String paymentId, long amount) {}

    record PaymentResponse(String result) {}

    record Total(long count, long amount) {}

    @GetMapping("/health")
    String health() {
        return "ok";
    }

    @PostMapping("/payments")
    ResponseEntity<PaymentResponse> accept(@RequestBody PaymentRequest request) {
        jdbc.sql("insert into payments (id, amount, status) values (:id, :amount, 'PENDING')")
                .param("id", request.paymentId())
                .param("amount", request.amount())
                .update();

        // 주 결제사에 먼저 보내고, 안 되면 보조 결제사에 보낸다.
        String via = "main";
        if (!charged("main", request)) {
            via = "backup";
            if (!charged("backup", request)) {
                throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE);
            }
        }
        jdbc.sql("update payments set status = 'PAID', via = :via where id = :id")
                .param("via", via)
                .param("id", request.paymentId())
                .update();
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(new PaymentResponse("ACCEPTED"));
    }

    private boolean charged(String via, PaymentRequest request) {
        try {
            return pay.charge(via, request.paymentId(), request.amount(), Duration.ofSeconds(1)) == 200;
        } catch (Exception e) {
            return false;
        }
    }

    @GetMapping("/payments/{paymentId}")
    Map<String, String> status(@PathVariable String paymentId) {
        List<Map<String, String>> rows = jdbc.sql("select status, via from payments where id = :id")
                .param("id", paymentId)
                .query((rs, n) -> rs.getString("via") == null
                        ? Map.of("status", rs.getString("status"))
                        : Map.of("status", rs.getString("status"), "via", rs.getString("via")))
                .list();
        if (rows.isEmpty()) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        }
        return rows.getFirst();
    }

    @GetMapping("/summary")
    Map<String, Total> summary() {
        Map<String, Total> totals = new HashMap<>(Map.of("main", new Total(0, 0), "backup", new Total(0, 0)));
        jdbc.sql("select via, count(*) as n, coalesce(sum(amount), 0) as total from payments where status = 'PAID' group by via")
                .query((rs, n) -> totals.put(rs.getString("via"), new Total(rs.getLong("n"), rs.getLong("total"))))
                .list();
        return totals;
    }
}
