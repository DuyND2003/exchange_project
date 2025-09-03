package com.gitbitex.marketdata.repository;

import com.gitbitex.enums.OrderSide;
import com.gitbitex.enums.OrderStatus;
import com.gitbitex.marketdata.entity.OrderEntity;
import com.gitbitex.openapi.model.PagedList;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.*;
import org.bson.conversions.Bson;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

/**
 * OrderRepository
 *
 * Layer: Repository (Data Access Layer)
 *
 * Nhiệm vụ chính:
 * - Quản lý dữ liệu lệnh (OrderEntity) trong MongoDB.
 * - Hỗ trợ tìm kiếm, phân trang, và lưu trữ (insert/update) các order.
 * - Tạo index để tối ưu query theo userId, productId, sequence.
 *
 * Hành vi:
 * - findByOrderId(orderId): Lấy một OrderEntity theo _id.
 *
 * - findAll(userId, productId, status, side, pageIndex, pageSize):
 *      + Cho phép lọc theo userId (ai đặt lệnh), productId (cặp giao dịch), status (OPEN, FILLED, CANCELLED…), side (BUY/SELL).
 *      + Kết hợp nhiều filter bằng AND.
 *      + Đếm tổng số kết quả (count).
 *      + Trả về danh sách order đã sort theo sequence giảm dần (order mới nhất trước), kèm phân trang (PagedList).
 *
 * - saveAll(orders):
 *      + Lưu nhiều order bằng bulkWrite.
 *      + Sử dụng ReplaceOneModel với upsert(true) → update nếu đã tồn tại, insert nếu chưa có.
 *      + ordered(false) → tăng hiệu năng batch, không yêu cầu thứ tự ghi.
 *
 * Thành phần sử dụng:
 * - OrderManager: xử lý logic quản lý lệnh và gọi repository này để đọc/ghi.
 * - Persistence threads: đồng bộ kết quả từ Matching Engine xuống DB.
 * - API Layer (OrderController): khi user query lịch sử lệnh, sẽ đọc dữ liệu qua repository này.
 *
 * => Đây là DAO trung tâm cho dữ liệu Order.
 *    Nó giúp tách biệt rõ ràng domain service (OrderManager, Matching Engine) với tầng persistence,
 *    đảm bảo việc lưu/đọc order nhanh, có index hỗ trợ, và dễ dàng phục vụ API real-time + history query.
 */
@Component
public class OrderRepository {
    private final MongoCollection<OrderEntity> collection;

    public OrderRepository(MongoDatabase database) {
        this.collection = database.getCollection(OrderEntity.class.getSimpleName().toLowerCase(), OrderEntity.class);
        this.collection.createIndex(Indexes.descending("userId", "productId", "sequence"));
    }

    public OrderEntity findByOrderId(String orderId) {
        return this.collection
                .find(Filters.eq("_id", orderId))
                .first();
    }

    public PagedList<OrderEntity> findAll(String userId, String productId, OrderStatus status, OrderSide side, int pageIndex,
                                          int pageSize) {
        Bson filter = Filters.empty();
        if (userId != null) {
            filter = Filters.and(Filters.eq("userId", userId), filter);
        }
        if (productId != null) {
            filter = Filters.and(Filters.eq("productId", productId), filter);
        }
        if (status != null) {
            filter = Filters.and(Filters.eq("status", status.name()), filter);
        }
        if (side != null) {
            filter = Filters.and(Filters.eq("side", side.name()), filter);
        }

        long count = this.collection.countDocuments(filter);
        List<OrderEntity> orders = this.collection
                .find(filter)
                .sort(Sorts.descending("sequence"))
                .skip(pageIndex - 1)
                .limit(pageSize)
                .into(new ArrayList<>());
        return new PagedList<>(orders, count);
    }

    public void saveAll(Collection<OrderEntity> orders) {
        List<WriteModel<OrderEntity>> writeModels = new ArrayList<>();
        for (OrderEntity item : orders) {
            Bson filter = Filters.eq("_id", item.getId());
            WriteModel<OrderEntity> writeModel = new ReplaceOneModel<>(filter, item, new ReplaceOptions().upsert(true));
            writeModels.add(writeModel);
        }
        collection.bulkWrite(writeModels, new BulkWriteOptions().ordered(false));
    }
}
