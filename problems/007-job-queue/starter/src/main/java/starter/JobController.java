package starter;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

/**
 * 작업 큐 문제의 출발용 서버.
 *
 * 일꾼이 하나씩 차례로 요청하면 설계서대로 동작한다. 여러 일꾼이 동시에 가져가면 규칙을 어긴다.
 * 어디가 어떻게 어긋나는지는 채점 결과가 알려 준다.
 */
@RestController
class JobController {

    private final JdbcClient jdbc;

    JobController(JdbcClient jdbc, Schema schema) {
        this.jdbc = jdbc;
    }

    record PutRequest(String payload) {}

    record PutResponse(String jobId) {}

    record LeaseRequest(String workerId, int max) {}

    record LeasedJob(String jobId, String payload, String leaseId) {}

    record LeaseResponse(List<LeasedJob> jobs) {}

    record AckResponse(String result) {}

    record Stats(long waiting, long leased, long done) {}

    record Candidate(long id, String payload) {}

    record Lease(long id, String status, boolean fresh) {}

    @GetMapping("/health")
    String health() {
        return "ok";
    }

    @PostMapping("/jobs")
    PutResponse put(@RequestBody PutRequest request) {
        long id = jdbc.sql("insert into jobs (payload) values (:payload) returning id")
                .param("payload", request.payload())
                .query(Long.class)
                .single();
        return new PutResponse(String.valueOf(id));
    }

    @PostMapping("/leases")
    LeaseResponse lease(@RequestBody LeaseRequest request) {
        // 기다리는 작업과, 빌려준 지 2초가 지난 작업을 찾는다.
        List<Candidate> candidates = jdbc.sql("""
                        select id, payload from jobs
                        where status = 'WAITING'
                           or (status = 'LEASED' and leased_at <= now() - interval '2 seconds')
                        order by id
                        limit :max""")
                .param("max", request.max())
                .query(Candidate.class)
                .list();
        // 찾은 작업을 하나씩 빌려준다.
        List<LeasedJob> leased = new ArrayList<>();
        for (Candidate job : candidates) {
            String leaseId = "l-" + UUID.randomUUID();
            jdbc.sql("""
                            update jobs set status = 'LEASED', lease_id = :lease, worker_id = :worker, leased_at = now()
                            where id = :id""")
                    .param("lease", leaseId)
                    .param("worker", request.workerId())
                    .param("id", job.id())
                    .update();
            leased.add(new LeasedJob(String.valueOf(job.id()), job.payload(), leaseId));
        }
        return new LeaseResponse(leased);
    }

    @PostMapping("/leases/{leaseId}/ack")
    AckResponse ack(@PathVariable String leaseId) {
        Lease lease = jdbc.sql("""
                        select id, status, leased_at > now() - interval '2 seconds' as fresh
                        from jobs where lease_id = :lease""")
                .param("lease", leaseId)
                .query(Lease.class)
                .optional()
                .orElse(null);
        if (lease == null) {
            // 그 뒤에 다른 일꾼에게 다시 나간 작업이다.
            return new AckResponse("EXPIRED");
        }
        if (lease.status().equals("DONE")) {
            return new AckResponse("DONE");
        }
        if (!lease.fresh()) {
            return new AckResponse("EXPIRED");
        }
        jdbc.sql("update jobs set status = 'DONE' where id = :id").param("id", lease.id()).update();
        return new AckResponse("DONE");
    }

    @GetMapping("/stats")
    Stats stats() {
        return jdbc.sql("""
                        select
                          count(*) filter (where status = 'WAITING'
                                              or (status = 'LEASED' and leased_at <= now() - interval '2 seconds')) as waiting,
                          count(*) filter (where status = 'LEASED' and leased_at > now() - interval '2 seconds') as leased,
                          count(*) filter (where status = 'DONE') as done
                        from jobs""")
                .query(Stats.class)
                .single();
    }
}
