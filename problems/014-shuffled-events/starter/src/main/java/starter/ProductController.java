package starter;

import java.util.List;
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
 * 뒤바뀌어 오는 이벤트 문제의 출발용 서버.
 *
 * 이벤트가 일어난 순서대로 한 번씩만 오면 설계서대로 동작한다. 순서가 바뀌거나 같은 이벤트가 다시 오면 규칙을 어긴다.
 * 어디가 어떻게 어긋나는지는 채점 결과가 알려 준다.
 */
@RestController
class ProductController {

    private final JdbcClient jdbc;

    ProductController(JdbcClient jdbc, Schema schema) {
        this.jdbc = jdbc;
    }

    record Event(String productId, int version, String type, String name, Long price, Long quantity) {}

    record EventBatch(List<Event> events) {}

    record Product(String name, long price, long sold) {}

    @GetMapping("/health")
    String health() {
        return "ok";
    }

    @PostMapping("/events")
    Map<String, String> receive(@RequestBody EventBatch batch) {
        for (Event event : batch.events()) {
            apply(event);
        }
        return Map.of("result", "OK");
    }

    /** 이벤트 하나를 상품에 반영한다. */
    private void apply(Event event) {
        switch (event.type()) {
            case "CREATED" -> jdbc.sql("insert into products (id, name, price) values (:id, :name, :price) on conflict do nothing")
                    .param("id", event.productId())
                    .param("name", event.name())
                    .param("price", event.price())
                    .update();
            case "NAME_CHANGED" -> jdbc.sql("update products set name = :name where id = :id")
                    .param("name", event.name())
                    .param("id", event.productId())
                    .update();
            case "PRICE_CHANGED" -> jdbc.sql("update products set price = :price where id = :id")
                    .param("price", event.price())
                    .param("id", event.productId())
                    .update();
            case "SOLD" -> jdbc.sql("update products set sold = sold + :quantity where id = :id")
                    .param("quantity", event.quantity())
                    .param("id", event.productId())
                    .update();
            case "DELETED" -> jdbc.sql("delete from products where id = :id")
                    .param("id", event.productId())
                    .update();
            default -> throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        }
    }

    @GetMapping("/products/{productId}")
    ResponseEntity<Product> get(@PathVariable String productId) {
        return jdbc.sql("select name, price, sold from products where id = :id")
                .param("id", productId)
                .query((row, n) -> new Product(row.getString("name"), row.getLong("price"), row.getLong("sold")))
                .optional()
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }
}
