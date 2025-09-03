package com.gitbitex.marketdata.repository;

import com.gitbitex.marketdata.entity.AppEntity;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * AppRepository
 *
 * Layer: Repository (Data Access Layer)
 *
 * Nhiệm vụ chính:
 * - Cung cấp các phương thức thao tác với AppEntity trong DB.
 * - Hiện tại mới chỉ là skeleton, các method trả về null hoặc chưa triển khai logic.
 *
 * Hành vi:
 * - findByUserId(userId): Tìm tất cả ứng dụng (AppEntity) thuộc về một user.
 * - findByAppId(appId): Tìm ứng dụng theo appId.
 * - save(appEntity): Lưu một AppEntity mới hoặc cập nhật entity đã có.
 * - deleteById(id): Xoá một AppEntity theo id.
 *
 * Thành phần sử dụng:
 * - AppManager (giả định): service layer sẽ gọi repository này để quản lý logic liên quan đến AppEntity.
 * - Các controller liên quan đến ứng dụng (nếu có) sẽ gián tiếp thao tác qua service → repository.
 *
 * => Đây là lớp DAO cho AppEntity, hiện đóng vai trò khung (skeleton).
 *    Khi triển khai thật, class này sẽ kết nối tới DB (MongoDB/MySQL/khác) để thực hiện CRUD cho AppEntity.
 */

@Component
public class AppRepository {

    public List<AppEntity> findByUserId(String userId) {
        return null;
    }

    public AppEntity findByAppId(String appId) {
        return null;
    }

    public void save(AppEntity appEntity) {

    }

    public void deleteById(String id) {

    }
}
