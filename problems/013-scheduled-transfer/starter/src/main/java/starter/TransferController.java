package starter;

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
 * 예약 이체 문제의 출발용 서버.
 *
 * 서버가 한 대이고 은행이 정상이면 설계서대로 동작한다. 서버가 두 대가 되면 규칙을 어긴다.
 * 어디가 어떻게 어긋나는지는 채점 결과가 알려 준다.
 */
@RestController
class TransferController {

    private final JdbcClient jdbc;
    private final TransferSender sender;

    TransferController(JdbcClient jdbc, TransferSender sender) {
        this.jdbc = jdbc;
        this.sender = sender;
    }

    record TransferRequest(String transferId, String from, String to, long amount, long runAt) {}

    @GetMapping("/health")
    String health() {
        return "ok";
    }

    @PostMapping("/transfers")
    ResponseEntity<Map<String, String>> schedule(@RequestBody TransferRequest request) {
        jdbc.sql("""
                        insert into transfers (id, from_account, to_account, amount, run_at, status)
                        values (:id, :from, :to, :amount, :runAt, 'SCHEDULED')""")
                .param("id", request.transferId())
                .param("from", request.from())
                .param("to", request.to())
                .param("amount", request.amount())
                .param("runAt", request.runAt())
                .update();
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(Map.of("result", "SCHEDULED"));
    }

    @PostMapping("/transfers/{transferId}/cancel")
    ResponseEntity<Map<String, String>> cancel(@PathVariable String transferId) {
        String result = sender.cancel(transferId).orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
        if (result.equals("TOO_LATE")) {
            return ResponseEntity.status(HttpStatus.CONFLICT).body(Map.of("error", result));
        }
        return ResponseEntity.ok(Map.of("result", result));
    }

    @GetMapping("/transfers/{transferId}")
    Map<String, String> status(@PathVariable String transferId) {
        return jdbc.sql("select status from transfers where id = :id")
                .param("id", transferId)
                .query(String.class)
                .optional()
                .map(status -> Map.of("status", status))
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
    }
}
