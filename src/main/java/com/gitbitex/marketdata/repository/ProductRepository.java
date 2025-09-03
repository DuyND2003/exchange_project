package com.gitbitex.marketdata.repository;

import com.gitbitex.marketdata.entity.ProductEntity;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.*;
import org.bson.conversions.Bson;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;

/**
 * ProductRepository
 *
 * Layer: Repository (Data Access Layer)
 *
 * Nhiệm vụ chính:
 * - Quản lý dữ liệu sản phẩm giao dịch (ProductEntity) trong MongoDB.
 * - Cho phép tìm kiếm theo id, lấy toàn bộ danh sách sản phẩm, và lưu mới/cập nhật sản phẩm.
 *
 * Hành vi:
 * - findById(id): Trả về ProductEntity theo _id (ví dụ: "BTC-USD").
 * - findAll(): Trả về toàn bộ danh sách ProductEntity hiện có.
 * - save(product):
 *      + Lưu hoặc cập nhật một ProductEntity vào DB.
 *      + Dùng ReplaceOneModel với upsert(true) → insert nếu chưa tồn tại, update nếu đã có.
 *      + bulkWrite với ordered(false) để tối ưu tốc độ.
 *
 * Thành phần sử dụng:
 * - ProductManager: gọi repository này để quản lý logic liên quan đến cặp giao dịch.
 * - API Layer (ProductController): khi client query danh sách sản phẩm/cặp giao dịch, dữ liệu được lấy từ repository này.
 * - Matching Engine: cần thông tin ProductEntity (min size, tick size, quote/base currency…) để xử lý khớp lệnh.
 *
 * => Đây là DAO chuyên trách cho dữ liệu Product.
 *    Nó giúp hệ thống dễ dàng quản lý danh sách cặp giao dịch, phục vụ cả việc cấu hình (admin thêm cặp mới)
 *    và hiển thị thông tin thị trường cho client.
 */
@Component
public class ProductRepository {
    private final MongoCollection<ProductEntity> mongoCollection;

    public ProductRepository(MongoDatabase database) {
        this.mongoCollection = database.getCollection(ProductEntity.class.getSimpleName().toLowerCase(), ProductEntity.class);
    }

    public ProductEntity findById(String id) {
        return this.mongoCollection.find(Filters.eq("_id", id)).first();
    }

    public List<ProductEntity> findAll() {
        return this.mongoCollection.find().into(new ArrayList<>());
    }

    public void save(ProductEntity product) {
        List<WriteModel<ProductEntity>> writeModels = new ArrayList<>();
        Bson filter = Filters.eq("_id", product.getId());
        WriteModel<ProductEntity> writeModel = new ReplaceOneModel<>(filter, product, new ReplaceOptions().upsert(true));
        writeModels.add(writeModel);
        this.mongoCollection.bulkWrite(writeModels, new BulkWriteOptions().ordered(false));
    }
}
