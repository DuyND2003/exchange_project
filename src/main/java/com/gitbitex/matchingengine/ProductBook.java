package com.gitbitex.matchingengine;

import com.gitbitex.matchingengine.message.ProductMessage;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
/**
 * ProductBook
 *
 * Quản lý danh sách các sản phẩm/cặp giao dịch (Product).
 *
 * Nhiệm vụ:
 * - Lưu map productId → Product.
 * - getAllProducts(): lấy tất cả sản phẩm.
 * - getProduct(productId): tìm sản phẩm theo id.
 * - putProduct(): thêm/ghi đè sản phẩm mới, đồng thời gửi ProductMessage để broadcast (Kafka/Redis).
 * - addProduct(): thêm sản phẩm vào bộ nhớ (dùng khi restore snapshot, không gửi message).
 *
 * Ý nghĩa:
 * - ProductBook chính là nơi lưu các cặp giao dịch đang được hỗ trợ.
 * - MatchingEngine tham chiếu ProductBook để kiểm tra tính hợp lệ khi đặt lệnh.
 * - Việc gửi ProductMessage đảm bảo client/DB nắm được thay đổi product mới.
 */

@Slf4j
@RequiredArgsConstructor
public class ProductBook {
    private final Map<String, Product> products = new HashMap<>();
    private final MessageSender messageSender;
    private final AtomicLong messageSequence;

    public Collection<Product> getAllProducts() {
        return products.values();
    }

    public Product getProduct(String productId) {
        return products.get(productId);
    }

    public void putProduct(Product product) {
        this.products.put(product.getId(), product);
        messageSender.send(productMessage(product.clone()));
    }

    public void addProduct(Product product) {
        this.products.put(product.getId(), product);
    }

    private ProductMessage productMessage(Product product) {
        ProductMessage message = new ProductMessage();
        message.setSequence(messageSequence.incrementAndGet());
        message.setProduct(product);
        return message;
    }
}
