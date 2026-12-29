package starter;

import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestClient;

/**
 * 느린 원본과 캐시 문제의 출발용 서버.
 *
 * 요청이 올 때마다 원본에 물어서 그대로 답한다.
 * 어디가 어떻게 어긋나는지는 채점 결과가 알려 준다.
 */
@RestController
class ProductController {

    private final RestClient origin;

    ProductController(@Value("${origin.url}") String originUrl) {
        this.origin = RestClient.create(originUrl);
    }

    @GetMapping("/health")
    String health() {
        return "ok";
    }

    @GetMapping("/products/{productId}")
    ResponseEntity<?> product(@PathVariable String productId) {
        return origin.get()
                .uri("/products/{id}", productId)
                .exchange((request, response) -> {
                    // 원본이 없다고 하면 404, 그 밖의 오류는 502 로 답한다.
                    if (response.getStatusCode().value() == 404) {
                        return ResponseEntity.status(HttpStatus.NOT_FOUND).body(Map.of("error", "NOT_FOUND"));
                    }
                    if (response.getStatusCode().isError()) {
                        return ResponseEntity.status(HttpStatus.BAD_GATEWAY).body(Map.of("error", "ORIGIN_ERROR"));
                    }
                    // 원본이 준 본문(id, price, version)을 그대로 돌려준다.
                    return ResponseEntity.ok()
                            .contentType(MediaType.APPLICATION_JSON)
                            .body(response.getBody().readAllBytes());
                });
    }
}
