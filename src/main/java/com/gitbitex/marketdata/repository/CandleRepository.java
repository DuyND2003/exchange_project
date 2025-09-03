package com.gitbitex.marketdata.repository;

import com.gitbitex.marketdata.entity.Candle;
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
 * CandleRepository
 *
 * Layer: Repository (Data Access Layer)
 *
 * Nhiệm vụ chính:
 * - Quản lý dữ liệu nến (Candle) trong MongoDB.
 * - Hỗ trợ CRUD và query có phân trang để phục vụ hiển thị biểu đồ giá (chart) và phân tích kỹ thuật.
 *
 * Hành vi:
 * - findById(id): Tìm một Candle theo _id.
 * - findAll(productId, granularity, pageIndex, pageSize):
 *      + Lọc theo productId (cặp giao dịch) và granularity (độ phân giải: 1m, 5m, 1h…).
 *      + Sắp xếp giảm dần theo time.
 *      + Hỗ trợ phân trang (PagedList).
 *      + Trả về cả danh sách candle và tổng số bản ghi (count).
 * - saveAll(candles):
 *      + Lưu danh sách Candle bằng bulkWrite.
 *      + Sử dụng ReplaceOneModel với upsert(true) → update nếu có, insert nếu chưa tồn tại.
 *
 * Thành phần sử dụng:
 * - CandleMaker (trong Bootstrap): tạo nến từ Trade data và gọi repository này để lưu.
 * - API layer / Chart service: query dữ liệu candle để trả về cho client (UI chart, bot…).
 *
 * => Đây là lớp DAO chuyên trách cho dữ liệu Candle (OHLCV).
 *    Nó kết nối trực tiếp tới MongoDB, hỗ trợ cả việc ghi đồng bộ (bulkWrite) lẫn đọc hiệu quả với filter + phân trang,
 *    phục vụ nhu cầu real-time chart và phân tích trong hệ thống giao dịch.
 */
@Component
public class CandleRepository {
    private final MongoCollection<Candle> mongoCollection;

    public CandleRepository(MongoDatabase database) {
        this.mongoCollection = database.getCollection(Candle.class.getSimpleName().toLowerCase(), Candle.class);
    }

    public Candle findById(String id) {
        return this.mongoCollection
                .find(Filters.eq("_id", id))
                .first();
    }

    public PagedList<Candle> findAll(String productId, Integer granularity, int pageIndex, int pageSize) {
        Bson filter = Filters.empty();
        if (productId != null) {
            filter = Filters.and(Filters.eq("productId", productId), filter);
        }
        if (granularity != null) {
            filter = Filters.and(Filters.eq("granularity", granularity), filter);
        }

        long count = this.mongoCollection.countDocuments(filter);
        List<Candle> candles = this.mongoCollection.find(filter)
                .sort(Sorts.descending("time"))
                .skip(pageIndex - 1)
                .limit(pageSize)
                .into(new ArrayList<>());
        return new PagedList<>(candles, count);
    }

    public void saveAll(Collection<Candle> candles) {
        List<WriteModel<Candle>> writeModels = new ArrayList<>();
        for (Candle item : candles) {
            Bson filter = Filters.eq("_id", item.getId());
            WriteModel<Candle> writeModel = new ReplaceOneModel<>(filter, item, new ReplaceOptions().upsert(true));
            writeModels.add(writeModel);
        }
        this.mongoCollection.bulkWrite(writeModels);
    }
}

