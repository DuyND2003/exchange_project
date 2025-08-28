package com.gitbitex.middleware.mongodb;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

// MongoProperties — class chứa thông tin cấu hình MongoDB lấy từ application.yml/properties
@ConfigurationProperties(prefix = "mongodb") // các key trong config file sẽ bắt đầu bằng "mongodb."
@Getter
@Setter
@Validated
public class MongoProperties {
    private String uri; // URI kết nối MongoDB, ví dụ: mongodb://localhost:27017
}
