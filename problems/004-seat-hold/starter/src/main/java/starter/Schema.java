package starter;

import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/** 서버가 뜰 때 표를 만든다. 데이터베이스는 단계마다 비어 있는 상태로 새로 뜬다. */
@Component
class Schema {

    Schema(JdbcClient jdbc, TransactionTemplate transaction) throws InterruptedException {
        // 서버 두 대가 동시에 뜨면서 같은 표를 만들면 한쪽이 실패할 수 있다. 그러면 잠깐 쉬었다가 다시 만든다.
        for (int attempt = 1; ; attempt++) {
            try {
                transaction.executeWithoutResult(status -> createTables(jdbc));
                return;
            } catch (DataAccessException e) {
                if (attempt == 10) {
                    throw e;
                }
                Thread.sleep(500);
            }
        }
    }

    private static void createTables(JdbcClient jdbc) {
        jdbc.sql("""
                create table if not exists shows (
                    id    varchar(64) primary key,
                    seats int not null
                )""").update();
        jdbc.sql("""
                create table if not exists seats (
                    show_id    varchar(64) not null,
                    seat       int not null,
                    state      varchar(8) not null,
                    hold_id    varchar(64),
                    user_id    varchar(64),
                    expires_at timestamptz,
                    primary key (show_id, seat)
                )""").update();
        jdbc.sql("create index if not exists seats_hold on seats (hold_id)").update();
    }
}
