package com.gitbitex.marketdata.repository;

import com.gitbitex.marketdata.entity.AccountEntity;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.*;
import org.bson.conversions.Bson;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

/**
 * AccountRepository
 *
 * Layer: Repository (Data Access Layer)
 *
 * Nhiệm vụ chính:
 * - Cung cấp các phương thức truy vấn và ghi dữ liệu cho AccountEntity trong MongoDB.
 * - Quản lý index để đảm bảo tính duy nhất (unique) theo cặp (userId, currency).
 *
 * Hành vi:
 * - findAccountsByUserId(userId): Lấy danh sách tất cả tài khoản của một user.
 * - saveAll(accounts): Lưu hoặc cập nhật nhiều AccountEntity cùng lúc bằng bulkWrite.
 *      + Dùng ReplaceOneModel với upsert(true) → nếu tồn tại thì update, nếu chưa có thì insert.
 *      + ordered(false) → tăng tốc độ khi batch lớn, không phụ thuộc thứ tự ghi.
 *
 * Thành phần sử dụng:
 * - AccountManager: gọi repository này để đọc/ghi dữ liệu account khi xử lý logic kinh doanh.
 * - AccountPersistenceThread (trong Bootstrap): đồng bộ account từ Kafka/Engine sang DB qua repository này.
 *
 * => Đây là lớp DAO chuyên trách cho AccountEntity, đóng vai trò cầu nối giữa domain service
 *    (AccountManager) và MongoDB, giúp tách biệt rõ ràng tầng business logic và tầng persistence.
 */
@Component
public class AccountRepository {
    private final MongoCollection<AccountEntity> collection;

    public AccountRepository(MongoDatabase database) {
        this.collection = database.getCollection(AccountEntity.class.getSimpleName().toLowerCase(), AccountEntity.class);
        this.collection.createIndex(Indexes.descending("userId", "currency"), new IndexOptions().unique(true));
    }

    public List<AccountEntity> findAccountsByUserId(String userId) {
        return collection
                .find(Filters.eq("userId", userId))
                .into(new ArrayList<>());
    }

    public void saveAll(Collection<AccountEntity> accounts) {
        List<WriteModel<AccountEntity>> writeModels = new ArrayList<>();
        for (AccountEntity item : accounts) {
            Bson filter = Filters.eq("userId", item.getUserId());
            filter = Filters.and(filter, Filters.eq("currency", item.getCurrency()));
            WriteModel<AccountEntity> writeModel = new ReplaceOneModel<>(filter, item, new ReplaceOptions().upsert(true));
            writeModels.add(writeModel);
        }
        collection.bulkWrite(writeModels, new BulkWriteOptions().ordered(false));
    }
}
