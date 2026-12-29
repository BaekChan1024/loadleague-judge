package starter;

import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/**
 * 다시 보낸 결제 문제의 출발용 서버.
 *
 * 한 번에 한 요청씩 보내면 설계서대로 동작한다. 같은 키의 요청이 동시에 오거나 한 계좌로 결제가 몰리면 규칙을 어긴다.
 * 어디가 어떻게 어긋나는지는 채점 결과가 알려 준다.
 */
@RestController
class PaymentController {

    private final JdbcClient jdbc;

    PaymentController(JdbcClient jdbc, Schema schema) {
        this.jdbc = jdbc;
    }

    record AccountRequest(long balance) {}

    record PaymentRequest(String accountId, long amount) {}

    record AccountStatus(long balance, int payments) {}

    /** 키로 저장해 둔 결제. 같은 키로 다시 오면 이것을 보고 답한다. */
    record SavedPayment(String accountId, long amount, String result, String paymentId) {}

    @GetMapping("/health")
    String health() {
        return "ok";
    }

    @PutMapping("/accounts/{accountId}")
    ResponseEntity<Void> open(@PathVariable String accountId, @RequestBody AccountRequest request) {
        jdbc.sql("insert into accounts (id, balance) values (:id, :balance)")
                .param("id", accountId)
                .param("balance", request.balance())
                .update();
        return ResponseEntity.noContent().build();
    }

    @GetMapping("/accounts/{accountId}")
    AccountStatus account(@PathVariable String accountId) {
        return jdbc.sql("select balance, payments from accounts where id = :id")
                .param("id", accountId)
                .query(AccountStatus.class)
                .optional()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
    }

    @PostMapping("/payments")
    ResponseEntity<Map<String, String>> pay(
            @RequestHeader(name = "Idempotency-Key", required = false) String key,
            @RequestBody PaymentRequest request) {
        if (key == null || key.isBlank()) {
            return ResponseEntity.badRequest().body(Map.of("error", "MISSING_KEY"));
        }
        Optional<SavedPayment> saved = find(key);
        if (saved.isPresent()) {
            SavedPayment before = saved.get();
            if (!before.accountId().equals(request.accountId()) || before.amount() != request.amount()) {
                return ResponseEntity.unprocessableContent().body(Map.of("error", "KEY_REUSED"));
            }
            return ResponseEntity.ok(body(before));
        }
        SavedPayment done = charge(request);
        jdbc.sql("""
                insert into payment_keys (idempotency_key, account_id, amount, result, payment_id)
                values (:key, :account, :amount, :result, :paymentId)""")
                .param("key", key)
                .param("account", done.accountId())
                .param("amount", done.amount())
                .param("result", done.result())
                .param("paymentId", done.paymentId())
                .update();
        return ResponseEntity.ok(body(done));
    }

    /** 잔액이 충분하면 금액만큼 빼고 결제 수를 하나 늘린다. 모자라면 거절한다. */
    private SavedPayment charge(PaymentRequest request) {
        AccountStatus account = account(request.accountId());
        if (account.balance() < request.amount()) {
            return new SavedPayment(request.accountId(), request.amount(), "DECLINED", null);
        }
        jdbc.sql("update accounts set balance = :balance, payments = :payments where id = :id")
                .param("balance", account.balance() - request.amount())
                .param("payments", account.payments() + 1)
                .param("id", request.accountId())
                .update();
        String paymentId = UUID.randomUUID().toString();
        return new SavedPayment(request.accountId(), request.amount(), "APPROVED", paymentId);
    }

    private Optional<SavedPayment> find(String key) {
        return jdbc.sql("""
                select account_id, amount, result, payment_id
                from payment_keys where idempotency_key = :key""")
                .param("key", key)
                .query(SavedPayment.class)
                .optional();
    }

    private static Map<String, String> body(SavedPayment payment) {
        if (payment.paymentId() == null) {
            return Map.of("result", payment.result());
        }
        return Map.of("result", payment.result(), "paymentId", payment.paymentId());
    }
}
