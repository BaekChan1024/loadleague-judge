package starter;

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
 * 선착순 쿠폰 문제의 출발용 서버.
 *
 * 한 번에 한 사람씩 요청하면 설계서대로 동작한다. 여러 사람이 동시에 요청하면 규칙을 어긴다.
 * 어디가 어떻게 어긋나는지는 채점 결과가 알려 준다.
 */
@RestController
class CouponController {

    private final JdbcClient jdbc;

    CouponController(JdbcClient jdbc, Schema schema) {
        this.jdbc = jdbc;
    }

    record EventRequest(int quantity) {}

    record IssueRequest(String userId) {}

    record IssueResponse(String result) {}

    record EventStatus(int quantity, int issued) {}

    record CouponStatus(boolean issued) {}

    @GetMapping("/health")
    String health() {
        return "ok";
    }

    @PutMapping("/events/{eventId}")
    ResponseEntity<Void> register(@PathVariable String eventId, @RequestBody EventRequest request) {
        jdbc.sql("insert into events (id, quantity) values (:id, :quantity)")
                .param("id", eventId)
                .param("quantity", request.quantity())
                .update();
        return ResponseEntity.noContent().build();
    }

    @PostMapping("/events/{eventId}/coupons")
    IssueResponse issue(@PathVariable String eventId, @RequestBody IssueRequest request) {
        int quantity = quantityOf(eventId);
        if (hasCoupon(eventId, request.userId())) {
            return new IssueResponse("ALREADY_ISSUED");
        }
        if (issuedCount(eventId) >= quantity) {
            return new IssueResponse("SOLD_OUT");
        }
        jdbc.sql("insert into coupons (event_id, user_id) values (:event, :user)")
                .param("event", eventId)
                .param("user", request.userId())
                .update();
        return new IssueResponse("ISSUED");
    }

    @GetMapping("/events/{eventId}")
    EventStatus status(@PathVariable String eventId) {
        return new EventStatus(quantityOf(eventId), issuedCount(eventId));
    }

    @GetMapping("/events/{eventId}/coupons/{userId}")
    CouponStatus coupon(@PathVariable String eventId, @PathVariable String userId) {
        quantityOf(eventId);
        return new CouponStatus(hasCoupon(eventId, userId));
    }

    private int quantityOf(String eventId) {
        return jdbc.sql("select quantity from events where id = :id")
                .param("id", eventId)
                .query(Integer.class)
                .optional()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
    }

    private int issuedCount(String eventId) {
        return jdbc.sql("select count(*) from coupons where event_id = :event")
                .param("event", eventId)
                .query(Integer.class)
                .single();
    }

    private boolean hasCoupon(String eventId, String userId) {
        return jdbc.sql("select count(*) from coupons where event_id = :event and user_id = :user")
                        .param("event", eventId)
                        .param("user", userId)
                        .query(Integer.class)
                        .single()
                > 0;
    }
}
