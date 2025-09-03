package com.gitbitex;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Cấu hình Spring cho app.
 *
 * - @Configuration: đánh dấu class là 1 bean cấu hình Spring.
 * - @EnableConfigurationProperties(AppProperties.class):
 *   cho phép Spring Boot bind AppProperties từ application.properties.
 * - @RequiredArgsConstructor: Lombok tạo constructor inject các dependency final.
 * - @Slf4j: có sẵn logger.
 *
 * Hiện tại class chưa có bean nào,
 * nhưng đây là nơi bạn có thể định nghĩa thêm các bean custom
 * (vd: KafkaTemplate, ObjectMapper, RestTemplate, ...).
 */
@SpringBootApplication
public class Application {

    public static void main(String[] args) {
        SpringApplication.run(Application.class, args);
    }

}
