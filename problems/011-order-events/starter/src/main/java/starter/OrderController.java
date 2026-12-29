package starter;

import java.util.Map;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

/**
 * 주문 이벤트 전달 문제의 출발용 서버.
 *
 * 주문을 바꾼 뒤 그 자리에서 받는 쪽에 이벤트를 보낸다. 받는 쪽이 정상이면 설계서대로 동작한다.
 * 받는 쪽이 정상이 아닐 때 어디가 어떻게 어긋나는지는 채점 결과가 알려 준다.
 */
@RestController
class OrderController {

    private final JdbcClient jdbc;
    private final EventSender events;

    OrderController(JdbcClient jdbc, EventSender events, Schema schema) {
        this.jdbc = jdbc;
        this.events = events;
    }

    record CreateRequest(String orderId, long amount) {}

    record OrderStatus(String status, long amount) {}

    @GetMapping("/health")
    String health() {
        return "ok";
    }

    @PostMapping("/orders")
    ResponseEntity<Map<String, String>> create(@RequestBody CreateRequest request) {
        int inserted = jdbc.sql("insert into orders (id, amount, status) values (:id, :amount, 'CREATED') on conflict do nothing")
                .param("id", request.orderId())
                .param("amount", request.amount())
                .update();
        if (inserted == 0) {
            return ResponseEntity.status(409).body(Map.of("error", "EXISTS"));
        }
        events.send(request.orderId(), 1, "ORDER_CREATED", request.amount());
        return ResponseEntity.status(201).body(Map.of("result", "CREATED"));
    }

    @PostMapping("/orders/{orderId}/pay")
    ResponseEntity<Map<String, String>> pay(@PathVariable String orderId) {
        return change(orderId, "PAID", "ORDER_PAID");
    }

    @PostMapping("/orders/{orderId}/cancel")
    ResponseEntity<Map<String, String>> cancel(@PathVariable String orderId) {
        return change(orderId, "CANCELLED", "ORDER_CANCELLED");
    }

    @GetMapping("/orders/{orderId}")
    ResponseEntity<OrderStatus> get(@PathVariable String orderId) {
        return jdbc.sql("select status, amount from orders where id = :id")
                .param("id", orderId)
                .query((row, n) -> new OrderStatus(row.getString("status"), row.getLong("amount")))
                .optional()
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }

    /** CREATED 인 주문만 바꾼다. 바꿨으면 이벤트를 보낸다. */
    private ResponseEntity<Map<String, String>> change(String orderId, String status, String type) {
        Long amount = jdbc.sql("update orders set status = :status where id = :id and status = 'CREATED' returning amount")
                .param("status", status)
                .param("id", orderId)
                .query(Long.class)
                .optional()
                .orElse(null);
        if (amount == null) {
            return ResponseEntity.status(409).body(Map.of("error", "INVALID_STATE"));
        }
        events.send(orderId, 2, type, amount);
        return ResponseEntity.ok(Map.of("result", status));
    }
}
