package starter;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** 보낼 시각이 된 이체를 은행에 보내고, 아직 보내지 않은 이체를 취소한다. */
@Component
class TransferSender {

    private final JdbcClient jdbc;
    private final BankClient bank;
    private final Set<String> sending = ConcurrentHashMap.newKeySet(); // 지금 보내고 있는 이체

    TransferSender(JdbcClient jdbc, BankClient bank, Schema schema) {
        this.jdbc = jdbc;
        this.bank = bank;
    }

    /** 보낼 시각이 된 이체를 읽어 계좌마다 하나씩 차례로 보낸다. 모두 끝나고 0.2초 뒤에 다시 읽는다. */
    @Scheduled(fixedDelay = 200)
    void sendDue() {
        Map<String, List<Transfer>> byAccount = readDue().stream().collect(Collectors.groupingBy(Transfer::fromAccount));
        try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
            for (List<Transfer> transfers : byAccount.values()) {
                threads.submit(() -> transfers.forEach(this::send));
            }
        }
    }

    private synchronized List<Transfer> readDue() {
        List<Transfer> due = jdbc.sql("""
                        select id, from_account, to_account, amount, run_at from transfers
                        where status = 'SCHEDULED' and run_at <= :now
                        order by run_at""")
                .param("now", System.currentTimeMillis())
                .query(Transfer.class)
                .list();
        due.forEach(transfer -> sending.add(transfer.id()));
        return due;
    }

    private void send(Transfer transfer) {
        try {
            if (bank.send(transfer) == 200) {
                jdbc.sql("update transfers set status = 'SENT' where id = :id").param("id", transfer.id()).update();
            }
        } catch (Exception e) {
            // 다음에 다시 읽어서 보낸다.
        } finally {
            sending.remove(transfer.id());
        }
    }

    /** 이체를 취소하고 결과를 돌려준다. 받은 적 없는 이체면 비어 있다. */
    synchronized Optional<String> cancel(String id) {
        if (sending.contains(id)) {
            return Optional.of("TOO_LATE");
        }
        Optional<String> status = jdbc.sql("select status from transfers where id = :id")
                .param("id", id)
                .query(String.class)
                .optional();
        if (status.isEmpty()) {
            return Optional.empty();
        }
        if (status.get().equals("SENT")) {
            return Optional.of("TOO_LATE");
        }
        jdbc.sql("update transfers set status = 'CANCELLED' where id = :id").param("id", id).update();
        return Optional.of("CANCELLED");
    }
}
