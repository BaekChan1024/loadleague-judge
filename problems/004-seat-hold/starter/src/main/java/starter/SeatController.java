package starter;

import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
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
 * 좌석 선점 문제의 출발용 서버.
 *
 * 한 번에 한 요청씩 보내면 설계서대로 동작한다. 같은 좌석에 요청이 동시에 오면 규칙을 어긴다.
 * 어디가 어떻게 어긋나는지는 채점 결과가 알려 준다.
 */
@RestController
class SeatController {

    private static final Duration HOLD_TTL = Duration.ofSeconds(2);

    private final JdbcClient jdbc;

    SeatController(JdbcClient jdbc, Schema schema) {
        this.jdbc = jdbc;
    }

    record ShowRequest(int seats) {}

    record HoldRequest(String userId, int seat) {}

    record ShowStatus(int seats, int sold) {}

    /** 좌석 한 줄. 선점이 없으면 holdId, userId, expiresAt 이 비어 있다. */
    record Seat(int seat, String state, String holdId, String userId, Instant expiresAt) {

        boolean heldAt(Instant now) {
            return state.equals("HELD") && expiresAt.isAfter(now);
        }
    }

    @GetMapping("/health")
    String health() {
        return "ok";
    }

    @PutMapping("/shows/{showId}")
    ResponseEntity<Void> register(@PathVariable String showId, @RequestBody ShowRequest request) {
        jdbc.sql("insert into shows (id, seats) values (:id, :seats)")
                .param("id", showId)
                .param("seats", request.seats())
                .update();
        jdbc.sql("insert into seats (show_id, seat, state) select :id, n, 'FREE' from generate_series(1, :seats) n")
                .param("id", showId)
                .param("seats", request.seats())
                .update();
        return ResponseEntity.noContent().build();
    }

    @PostMapping("/shows/{showId}/holds")
    Map<String, String> hold(@PathVariable String showId, @RequestBody HoldRequest request) {
        Seat seat = seatOf(showId, request.seat());
        Instant now = Instant.now();
        if (seat.state().equals("SOLD") || seat.heldAt(now)) {
            return Map.of("result", "TAKEN");
        }
        String holdId = "h-" + UUID.randomUUID();
        jdbc.sql("""
                update seats set state = 'HELD', hold_id = :holdId, user_id = :userId, expires_at = :expiresAt
                where show_id = :show and seat = :seat""")
                .param("holdId", holdId)
                .param("userId", request.userId())
                .param("expiresAt", Timestamp.from(now.plus(HOLD_TTL)))
                .param("show", showId)
                .param("seat", request.seat())
                .update();
        return Map.of("result", "HELD", "holdId", holdId);
    }

    @PostMapping("/shows/{showId}/holds/{holdId}/confirm")
    Map<String, String> confirm(@PathVariable String showId, @PathVariable String holdId) {
        Seat seat = jdbc.sql("select seat, state, hold_id, user_id, expires_at from seats where show_id = :show and hold_id = :holdId")
                .param("show", showId)
                .param("holdId", holdId)
                .query(SeatController::toSeat)
                .optional()
                .orElse(null);
        if (seat == null || !seat.heldAt(Instant.now())) {
            return Map.of("result", "EXPIRED");
        }
        jdbc.sql("update seats set state = 'SOLD' where show_id = :show and seat = :seat")
                .param("show", showId)
                .param("seat", seat.seat())
                .update();
        return Map.of("result", "CONFIRMED");
    }

    @GetMapping("/shows/{showId}/seats/{seat}")
    Map<String, String> seat(@PathVariable String showId, @PathVariable int seat) {
        Seat s = seatOf(showId, seat);
        if (s.state().equals("SOLD")) {
            return Map.of("state", "SOLD", "userId", s.userId());
        }
        return Map.of("state", s.heldAt(Instant.now()) ? "HELD" : "FREE");
    }

    @GetMapping("/shows/{showId}")
    ShowStatus show(@PathVariable String showId) {
        int seats = jdbc.sql("select seats from shows where id = :id")
                .param("id", showId)
                .query(Integer.class)
                .optional()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
        int sold = jdbc.sql("select count(*) from seats where show_id = :id and state = 'SOLD'")
                .param("id", showId)
                .query(Integer.class)
                .single();
        return new ShowStatus(seats, sold);
    }

    private Seat seatOf(String showId, int seat) {
        return jdbc.sql("select seat, state, hold_id, user_id, expires_at from seats where show_id = :show and seat = :seat")
                .param("show", showId)
                .param("seat", seat)
                .query(SeatController::toSeat)
                .optional()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
    }

    private static Seat toSeat(java.sql.ResultSet row, int n) throws java.sql.SQLException {
        Timestamp expires = row.getTimestamp("expires_at");
        return new Seat(row.getInt("seat"), row.getString("state"), row.getString("hold_id"), row.getString("user_id"),
                expires == null ? null : expires.toInstant());
    }
}
