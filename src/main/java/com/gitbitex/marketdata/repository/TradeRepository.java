package com.gitbitex.marketdata.repository;

import com.gitbitex.marketdata.entity.TradeEntity;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.*;
import org.bson.conversions.Bson;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

/**
 * TradeRepository
 *
 * Layer: Repository (Data Access Layer)
 *
 * Nhiệm vụ chính:
 * - Quản lý dữ liệu TradeEntity trong MongoDB.
 * - Lưu trữ và truy vấn lịch sử giao dịch (trade) đã khớp của từng sản phẩm (productId).
 * - Tạo index theo (productId, sequence) để tối ưu tốc độ query lịch sử theo sản phẩm.
 *
 * Hành vi:
 * - findByProductId(productId, limit):
 *      + Lấy danh sách các TradeEntity mới nhất của một cặp giao dịch.
 *      + Sắp xếp giảm dần theo sequence (trade gần nhất trước).
 *      + Giới hạn số lượng bản ghi trả về bằng limit.
 *
 * - saveAll(trades):
 *      + Lưu nhiều TradeEntity cùng lúc bằng bulkWrite.
 *      + Sử dụng ReplaceOneModel với upsert(true) → update nếu đã tồn tại, insert nếu chưa có.
 *      + ordered(false) → tăng hiệu năng batch ghi.
 *
 * Thành phần sử dụng:
 * - TradeManager: gọi repository này để quản lý logic liên quan đến trade.
 * - TickerThread / CandleMaker: đọc dữ liệu trade mới nhất để cập nhật ticker và tạo nến OHLCV.
 * - API Layer (TradeController): trả về lịch sử trade cho client (UI chart, sổ lệnh, bot).
 *
 * => Đây là DAO cốt lõi cho dữ liệu Trade.
 *    Nó giúp hệ thống có thể truy vấn nhanh lịch sử giao dịch để hiển thị cho client,
 *    đồng thời lưu trữ bền vững kết quả khớp lệnh từ Matching Engine.
 */

@Component
public class TradeRepository {
    private final MongoCollection<TradeEntity> collection;

    public TradeRepository(MongoDatabase database) {
        this.collection = database.getCollection(TradeEntity.class.getSimpleName().toLowerCase(), TradeEntity.class);
        this.collection.createIndex(Indexes.descending("productId", "sequence"));
    }

    public List<TradeEntity> findByProductId(String productId, int limit) {
        return this.collection.find(Filters.eq("productId", productId))
                .sort(Sorts.descending("sequence"))
                .limit(limit)
                .into(new ArrayList<>());
    }

    public void saveAll(Collection<TradeEntity> trades) {
        List<WriteModel<TradeEntity>> writeModels = new ArrayList<>();
        for (TradeEntity item : trades) {
            Bson filter = Filters.eq("_id", item.getId());
            WriteModel<TradeEntity> writeModel = new ReplaceOneModel<>(filter, item, new ReplaceOptions().upsert(true));
            writeModels.add(writeModel);
        }
        collection.bulkWrite(writeModels, new BulkWriteOptions().ordered(false));
    }

}
