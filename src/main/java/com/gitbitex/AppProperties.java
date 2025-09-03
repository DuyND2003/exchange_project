package com.gitbitex;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;
/**
 * Cấu hình application-level cho Gitbitex.
 *
 * - @ConfigurationProperties(prefix = "gbe"):
 *   Spring Boot sẽ tự động map các property trong file
 *   application.properties (hoặc application.yml) có prefix "gbe."
 *   vào các field ở đây.
 *
 * Ví dụ trong application.properties:
 *   gbe.matchingEngineCommandTopic=engine-command
 *   gbe.matchingEngineMessageTopic=engine-message
 *
 * → Lúc runtime: các field sẽ được gán tự động.
 *
 * - @Validated: cho phép validate property (vd: @NotBlank).
 * - @Getter/@Setter: Lombok sinh getter/setter.
 */
@ConfigurationProperties(prefix = "gbe")
@Getter
@Setter
@Validated
public class AppProperties {
    private String matchingEngineCommandTopic;
    private String matchingEngineMessageTopic;
}
