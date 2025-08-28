package com.gitbitex.middleware.redis;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@ConfigurationProperties(prefix = "redis")
@Getter
@Setter
@Validated
public class RedisProperties {
    private String address;   // ví dụ: redis://127.0.0.1:6379
    private String password;  // nếu Redis có bật password
}