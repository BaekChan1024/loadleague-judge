package starter;

import java.util.ArrayList;
import java.util.List;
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
 * 계좌 이체 문제의 출발용 서버.
 *
 * 한 번에 한 요청씩 보내면 설계서대로 동작한다. 이체가 동시에 들어오면 규칙을 어긴다.
 * 어디가 어떻게 어긋나는지는 채점 결과가 알려 준다.
 */
@RestController
class TransferController {

    private final JdbcClient jdbc;

    TransferController(JdbcClient jdbc, Schema schema) {
        this.jdbc = jdbc;
    }

    record AccountRequest(long balance) {}

    record TransferRequest(String from, String to, long amount) {}

    record TransferResponse(String result) {}

    record Balance(long balance) {}

    record AccountBalance(String id, long balance) {}

    record AccountList(List<AccountBalance> accounts) {}

    @GetMapping("/health")
    String health() {
        return "ok";
    }

    @PutMapping("/accounts/{accountId}")
    ResponseEntity<Void> create(@PathVariable String accountId, @RequestBody AccountRequest request) {
        jdbc.sql("insert into accounts (id, balance) values (:id, :balance)")
                .param("id", accountId)
                .param("balance", request.balance())
                .update();
        return ResponseEntity.noContent().build();
    }

    @PostMapping("/transfers")
    TransferResponse transfer(@RequestBody TransferRequest request) {
        long from = balanceOf(request.from());
        long to = balanceOf(request.to());
        if (from < request.amount()) {
            return new TransferResponse("INSUFFICIENT");
        }
        setBalance(request.from(), from - request.amount());
        setBalance(request.to(), to + request.amount());
        return new TransferResponse("OK");
    }

    @GetMapping("/accounts/{accountId}")
    Balance balance(@PathVariable String accountId) {
        return new Balance(balanceOf(accountId));
    }

    @GetMapping("/accounts")
    AccountList accounts() {
        List<String> ids = jdbc.sql("select id from accounts order by id").query(String.class).list();
        List<AccountBalance> out = new ArrayList<>();
        for (String id : ids) {
            out.add(new AccountBalance(id, balanceOf(id)));
        }
        return new AccountList(out);
    }

    private long balanceOf(String accountId) {
        return jdbc.sql("select balance from accounts where id = :id")
                .param("id", accountId)
                .query(Long.class)
                .optional()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
    }

    private void setBalance(String accountId, long balance) {
        jdbc.sql("update accounts set balance = :balance where id = :id")
                .param("id", accountId)
                .param("balance", balance)
                .update();
    }
}
