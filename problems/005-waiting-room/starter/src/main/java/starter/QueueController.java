package starter;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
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
 * 대기열 문제의 출발용 서버.
 *
 * 한 번에 한 요청씩 보내면 설계서대로 동작한다. 요청이 동시에 오면 규칙을 어긴다.
 * 어디가 어떻게 어긋나는지는 채점 결과가 알려 준다.
 */
@RestController
class QueueController {

    private final JdbcClient jdbc;

    QueueController(JdbcClient jdbc, Schema schema) {
        this.jdbc = jdbc;
    }

    record QueueRequest(int capacity) {}

    record JoinRequest(String userId) {}

    @GetMapping("/health")
    String health() {
        return "ok";
    }

    @PutMapping("/queues/{queueId}")
    ResponseEntity<Void> register(@PathVariable String queueId, @RequestBody QueueRequest request) {
        jdbc.sql("insert into queues (id, capacity) values (:id, :capacity)")
                .param("id", queueId)
                .param("capacity", request.capacity())
                .update();
        return ResponseEntity.noContent().build();
    }

    @PostMapping("/queues/{queueId}/tickets")
    Map<String, Object> join(@PathVariable String queueId, @RequestBody JoinRequest request) {
        capacityOf(queueId);
        long id = jdbc.sql("insert into tickets (queue_id, user_id, state) values (:queue, :user, 'WAITING') returning id")
                .param("queue", queueId)
                .param("user", request.userId())
                .query(Long.class)
                .single();
        admit(queueId);
        Map<String, Object> body = describe(queueId, id);
        body.put("ticketId", "t-" + id);
        return body;
    }

    @GetMapping("/queues/{queueId}/tickets/{ticketId}")
    Map<String, Object> ticket(@PathVariable String queueId, @PathVariable String ticketId) {
        long id = idOf(ticketId);
        stateOf(queueId, id);
        admit(queueId);
        return describe(queueId, id);
    }

    @PostMapping("/queues/{queueId}/tickets/{ticketId}/leave")
    Map<String, Object> leave(@PathVariable String queueId, @PathVariable String ticketId) {
        long id = idOf(ticketId);
        stateOf(queueId, id);
        jdbc.sql("update tickets set state = 'DONE' where id = :id and state = 'ACTIVE'").param("id", id).update();
        admit(queueId);
        return Map.of("result", "LEFT");
    }

    @GetMapping("/queues/{queueId}")
    Map<String, Object> queue(@PathVariable String queueId) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("capacity", capacityOf(queueId));
        body.put("active", count(queueId, "ACTIVE"));
        body.put("waiting", count(queueId, "WAITING"));
        return body;
    }

    /** 빈자리가 있으면 기다리는 사람을 앞에서부터 빈자리만큼 들여보낸다. */
    private void admit(String queueId) {
        int free = capacityOf(queueId) - count(queueId, "ACTIVE");
        if (free <= 0) {
            return;
        }
        List<Long> first = jdbc.sql("select id from tickets where queue_id = :queue and state = 'WAITING' order by id limit :n")
                .param("queue", queueId)
                .param("n", free)
                .query(Long.class)
                .list();
        for (long id : first) {
            setState(id, "ACTIVE");
        }
    }

    /** 번호표의 상태와, 기다리는 중이면 내 앞에 기다리는 사람 수. */
    private Map<String, Object> describe(String queueId, long id) {
        String state = stateOf(queueId, id);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("state", state);
        if ("WAITING".equals(state)) {
            body.put("ahead", waitingAhead(queueId, id));
        }
        return body;
    }

    private int capacityOf(String queueId) {
        return jdbc.sql("select capacity from queues where id = :id")
                .param("id", queueId)
                .query(Integer.class)
                .optional()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
    }

    private int count(String queueId, String state) {
        return jdbc.sql("select count(*) from tickets where queue_id = :queue and state = :state")
                .param("queue", queueId)
                .param("state", state)
                .query(Integer.class)
                .single();
    }

    private int waitingAhead(String queueId, long id) {
        return jdbc.sql("select count(*) from tickets where queue_id = :queue and state = 'WAITING' and id < :id")
                .param("queue", queueId)
                .param("id", id)
                .query(Integer.class)
                .single();
    }

    private String stateOf(String queueId, long id) {
        return jdbc.sql("select state from tickets where queue_id = :queue and id = :id")
                .param("queue", queueId)
                .param("id", id)
                .query(String.class)
                .optional()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
    }

    private void setState(long id, String state) {
        jdbc.sql("update tickets set state = :state where id = :id").param("id", id).param("state", state).update();
    }

    private static long idOf(String ticketId) {
        try {
            return Long.parseLong(ticketId.substring(2));
        } catch (RuntimeException e) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        }
    }
}
