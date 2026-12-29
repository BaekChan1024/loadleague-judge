package starter;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/**
 * 실시간 랭킹 문제의 출발용 서버.
 *
 * 한 번에 한 요청씩 보내면 설계서대로 동작한다. 요청이 동시에 들어오면 규칙을 어긴다.
 * 어디가 어떻게 어긋나는지는 채점 결과가 알려 준다.
 */
@RestController
class LeaderboardController {

    private final JdbcClient jdbc;
    private final TransactionTemplate transaction;

    LeaderboardController(JdbcClient jdbc, TransactionTemplate transaction, Schema schema) {
        this.jdbc = jdbc;
        this.transaction = transaction;
    }

    record ScoreRequest(String userId, long points) {}

    record BulkRequest(List<ScoreRequest> scores) {}

    record ScoreResponse(long score) {}

    record Entry(long rank, String userId, long score) {}

    record TopResponse(List<Entry> entries) {}

    record UserRank(long rank, long score) {}

    @GetMapping("/health")
    String health() {
        return "ok";
    }

    @PostMapping("/scores")
    ScoreResponse add(@RequestBody ScoreRequest request) {
        return new ScoreResponse(addPoints(request.userId(), request.points()));
    }

    @PostMapping("/scores/bulk")
    ResponseEntity<Void> addAll(@RequestBody BulkRequest request) {
        // 여러 사람을 한 트랜잭션으로 저장한다.
        transaction.executeWithoutResult(status -> {
            for (ScoreRequest score : request.scores()) {
                addPoints(score.userId(), score.points());
            }
        });
        return ResponseEntity.noContent().build();
    }

    @GetMapping("/ranking/top")
    TopResponse top() {
        List<Entry> entries = new ArrayList<>();
        jdbc.sql("select user_id, score from scores order by score desc, user_id limit 10")
                .query((row, n) -> new Entry(n + 1, row.getString("user_id"), row.getLong("score")))
                .list()
                .forEach(entries::add);
        return new TopResponse(entries);
    }

    @GetMapping("/ranking/users/{userId}")
    UserRank rank(@PathVariable String userId) {
        long score = scoreOf(userId).orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
        // 나보다 위에 있는 사람 수에 1을 더한다.
        long above = jdbc.sql("select count(*) from scores where score > :score or (score = :score and user_id < :user)")
                .param("score", score)
                .param("user", userId)
                .query(Long.class)
                .single();
        return new UserRank(above + 1, score);
    }

    /** 점수를 더하고, 그 사람의 합계를 돌려준다. */
    private long addPoints(String userId, long points) {
        Optional<Long> current = scoreOf(userId);
        long total = current.orElse(0L) + points;
        if (current.isPresent()) {
            jdbc.sql("update scores set score = :score where user_id = :user")
                    .param("score", total)
                    .param("user", userId)
                    .update();
        } else {
            jdbc.sql("insert into scores (user_id, score) values (:user, :score)")
                    .param("user", userId)
                    .param("score", total)
                    .update();
        }
        return total;
    }

    private Optional<Long> scoreOf(String userId) {
        return jdbc.sql("select score from scores where user_id = :user")
                .param("user", userId)
                .query(Long.class)
                .optional();
    }
}
