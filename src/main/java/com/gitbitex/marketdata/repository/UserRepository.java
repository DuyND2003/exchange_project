package com.gitbitex.marketdata.repository;

import com.gitbitex.marketdata.entity.User;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.client.model.Indexes;
import org.springframework.stereotype.Component;

/**
 * UserRepository
 *
 * Layer: Repository (Data Access Layer)
 *
 * Nhiệm vụ chính:
 * - Quản lý dữ liệu User trong MongoDB.
 * - Cung cấp các phương thức tìm kiếm và lưu trữ user.
 * - Tạo index unique trên email để đảm bảo mỗi email chỉ tồn tại một lần trong hệ thống.
 *
 * Hành vi:
 * - findByEmail(email):
 *      + Tìm user theo email (thường dùng trong đăng ký/đăng nhập).
 * - findByUserId(userId):
 *      + Tìm user theo _id (userId).
 * - save(user):
 *      + Thêm một user mới vào collection.
 *      + Không xử lý update → nếu cần update phải triển khai thêm phương thức khác.
 *
 * Thành phần sử dụng:
 * - UserManager: gọi repository này để thực hiện đăng ký user, kiểm tra trùng email, tìm user.
 * - Auth flow (AuthInterceptor, Login API): kiểm tra email và truy xuất thông tin user.
 *
 * => Đây là DAO cơ bản cho User.
 *    Nó đóng vai trò kết nối giữa tầng business logic (UserManager) và MongoDB,
 *    đảm bảo dữ liệu user được lưu và truy vấn đúng, với ràng buộc duy nhất trên email để tránh trùng lặp.
 */
@Component
public class UserRepository {
    private final MongoCollection<User> collection;

    public UserRepository(MongoDatabase database) {
        this.collection = database.getCollection(User.class.getSimpleName().toLowerCase(), User.class);
        this.collection.createIndex(Indexes.descending("email"), new IndexOptions().unique(true));
    }

    public User findByEmail(String email) {
        return this.collection
                .find(Filters.eq("email", email))
                .first();
    }

    public User findByUserId(String userId) {
        return this.collection
                .find(Filters.eq("_id", userId))
                .first();
    }

    public void save(User user) {
        this.collection.insertOne(user);
    }

}
