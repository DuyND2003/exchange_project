package com.gitbitex.middleware.redis;

import lombok.RequiredArgsConstructor;
import org.redisson.Redisson;
import org.redisson.api.RedissonClient;
import org.redisson.config.Config;
import org.redisson.config.SingleServerConfig;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * RedisConfig
 *
 * - Cấu hình RedissonClient để làm việc với Redis trong ứng dụng Spring Boot.
 * - Tạo bean `RedissonClient` dùng chế độ single-server.
 * - Thiết lập:
 *   + Address từ cấu hình (`RedisProperties`).
 *   + Connection pool size = 200.
 *   + Password (nếu có).
 * - Bean sẽ tự động gọi `shutdown()` khi Spring shutdown.
 */
@Configuration
@RequiredArgsConstructor
@EnableConfigurationProperties(RedisProperties.class)
@ConditionalOnClass(RedissonClient.class)
public class RedisConfig {

    @Bean(destroyMethod = "shutdown")
    public RedissonClient redissonClient(RedisProperties redisProperties) {
        Config config = new Config();
        SingleServerConfig singleServerConfig = config.useSingleServer();

        singleServerConfig.setAddress(redisProperties.getAddress());
        singleServerConfig.setConnectionPoolSize(200);

        if (redisProperties.getPassword() != null && !"".equals(redisProperties.getPassword().trim())) {
            singleServerConfig.setPassword(redisProperties.getPassword());
        }

        return Redisson.create(config);
    }
}




