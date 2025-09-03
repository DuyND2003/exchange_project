package com.gitbitex.marketdata.manager;

import com.gitbitex.marketdata.entity.OrderEntity;
import com.gitbitex.marketdata.repository.FillRepository;
import com.gitbitex.marketdata.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.Collection;

/**
 * OrderManager
 *
 * Layer: Domain Service (Business Logic Layer)
 *
 * Nhiệm vụ chính:
 * - Quản lý dữ liệu đơn hàng (OrderEntity).
 * - Làm việc với OrderRepository để đọc/ghi dữ liệu xuống DB.
 * - Kết hợp với FillRepository khi cần xử lý thông tin khớp lệnh (fills).
 * - Đo thời gian lưu dữ liệu và ghi log để theo dõi hiệu năng.
 *
 * Hành vi:
 * - saveAll(orders): Lưu nhiều order xuống DB (insert/update).
 *      + Bỏ qua nếu danh sách rỗng.
 *      + Đo thời gian và log số lượng order đã lưu cùng thời gian thực thi.
 *
 * Thành phần sử dụng:
 * - OrderPersistenceThread: chạy nền để lấy dữ liệu order từ Kafka/engine rồi gọi saveAll.
 * - FeedMessageListener: có thể dùng để broadcast order update ra WebSocket sau khi được cập nhật.
 *
 * => Đây là dịch vụ trung gian quản lý đơn hàng, đảm bảo việc persist (ghi nhận) dữ liệu order
 *    từ Matching Engine sang database một cách an toàn, có log phục vụ giám sát.
 */

@Component
@Slf4j
@RequiredArgsConstructor
public class OrderManager {
    private final OrderRepository orderRepository;
    private final FillRepository fillRepository;

    public void saveAll(Collection<OrderEntity> orders) {
        if (orders.isEmpty()) {
            return;
        }
        long t1 = System.currentTimeMillis();
        orderRepository.saveAll(orders);
        logger.info("saved {} order(s) ({}ms)", orders.size(), System.currentTimeMillis() - t1);
    }
}
