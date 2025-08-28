package com.gitbitex.middleware.mongodb;

import com.mongodb.MongoClientSettings;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import lombok.RequiredArgsConstructor;
import org.bson.codecs.configuration.CodecRegistry;
import org.bson.codecs.pojo.PojoCodecProvider;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import static org.bson.codecs.configuration.CodecRegistries.fromProviders;
import static org.bson.codecs.configuration.CodecRegistries.fromRegistries;

// MongoDbConfig — cấu hình MongoDB client & database cho ứng dụng Spring Boot
@Configuration
@RequiredArgsConstructor
@EnableConfigurationProperties(MongoProperties.class) // cho phép binding giá trị từ application.yml/properties vào MongoProperties
public class MongoDbConfig {

    // Bean MongoClient (kết nối MongoDB) — sử dụng URI từ MongoProperties
    @Bean(destroyMethod = "close") // close() sẽ được gọi khi Spring shutdown
    public MongoClient mongoClient(MongoProperties mongoProperties) {
        return MongoClients.create(mongoProperties.getUri()); // tạo MongoClient từ URI cấu hình
    }

    // Bean MongoDatabase — trả về instance database "gitbitex" với CodecRegistry hỗ trợ mapping POJO
    @Bean
    public MongoDatabase database(MongoClient mongoClient) {
        // CodecRegistry: cho phép tự động convert giữa Java POJO <-> BSON
        CodecRegistry pojoCodecRegistry = fromRegistries(
                MongoClientSettings.getDefaultCodecRegistry(),
                fromProviders(PojoCodecProvider.builder().automatic(true).build())
        );

        // Truy cập DB "gitbitex" kèm codec registry để làm việc với entity
        return mongoClient.getDatabase("gitbitex").withCodecRegistry(pojoCodecRegistry);
    }
}


