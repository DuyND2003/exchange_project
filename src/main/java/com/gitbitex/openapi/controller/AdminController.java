package com.gitbitex.openapi.controller;

import com.gitbitex.marketdata.entity.ProductEntity;
import com.gitbitex.marketdata.entity.User;
import com.gitbitex.marketdata.manager.AccountManager;
import com.gitbitex.marketdata.manager.UserManager;
import com.gitbitex.marketdata.repository.ProductRepository;
import com.gitbitex.matchingengine.command.CancelOrderCommand;
import com.gitbitex.matchingengine.command.DepositCommand;
import com.gitbitex.matchingengine.command.MatchingEngineCommandProducer;
import com.gitbitex.matchingengine.command.PutProductCommand;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
import lombok.Setter;
import org.springframework.web.bind.annotation.*;

import javax.validation.Valid;
import javax.validation.constraints.NotBlank;
import java.math.BigDecimal;
import java.util.UUID;

/**
 * AdminController
 *
 * REST API cho admin thao tác trực tiếp với hệ thống.
 *
 * Endpoint chính:
 * - GET /api/admin/createUser: tạo mới user (hoặc trả về user nếu đã tồn tại).
 * - GET /api/admin/deposit: nạp tiền cho user, tạo DepositCommand gửi sang Matching Engine.
 * - PUT /api/admin/products: thêm hoặc cập nhật product (cặp giao dịch), lưu DB và sync sang Matching Engine.
 * - cancelOrder(): hủy một order bằng CancelOrderCommand (không public endpoint).
 *
 * Ý nghĩa:
 * - AdminController là “cổng” cho các thao tác quản trị, không phải API cho trader.
 * - Tất cả hành động đều được chuyển thành Command gửi tới Matching Engine để xử lý đồng bộ với hệ thống khớp lệnh.
 */
@RestController
@RequiredArgsConstructor
public class AdminController {
    private final MatchingEngineCommandProducer producer; // gửi lệnh tới Matching Engine (xử lý giao dịch)
    private final AccountManager accountManager;
    private final ProductRepository productRepository;
    private final UserManager userManager;

    @GetMapping("/api/admin/createUser")
    public User createUser(String email, String password) {
        // nếu user đã tồn tại thì trả về luôn, nếu chưa thì tạo mới
        User user = userManager.getUser(email, password);
        if (user != null) {
            return user;
        }
        return userManager.createUser(email, password);
    }

    // // Nạp tiền vào tài khoản user bằng cách tạo DepositCommand và gửi sang Matching Engine
    @GetMapping("/api/admin/deposit")
    public String deposit(@RequestParam String userId,
                          @RequestParam String currency,
                          @RequestParam String amount) {
        DepositCommand command = new DepositCommand();
        command.setUserId(userId);
        command.setCurrency(currency);
        command.setAmount(new BigDecimal(amount)); // BigDecimal để giữ độ chính xác cho tiền tệ
        command.setTransactionId(UUID.randomUUID().toString()); // transactionId duy nhất cho mỗi giao dịch
        producer.send(command, null); // gửi command sang Matching Engine (xử lý bất đồng bộ)
        return "ok";
    }

    // Tạo hoặc cập nhật sản phẩm giao dịch (cặp BASE-QUOTE) và đồng bộ sang Matching Engine
    @PutMapping("/api/admin/products")
    public ProductEntity saveProduct(@RequestBody @Valid PutProductRequest request) {
        // productId chuẩn hóa dạng BASE-QUOTE (vd: BTC-USD)
        String productId = request.getBaseCurrency() + "-" + request.getQuoteCurrency();

        ProductEntity product = new ProductEntity();
        product.setId(productId);
        product.setBaseCurrency(request.baseCurrency);
        product.setQuoteCurrency(request.quoteCurrency);
        product.setBaseScale(6);   // ví dụ BTC có thể 0.000001
        product.setQuoteScale(2);  // ví dụ USD có 2 số thập phân
        product.setBaseMinSize(BigDecimal.ZERO);
        product.setBaseMaxSize(new BigDecimal("100000000"));
        product.setQuoteMinSize(BigDecimal.ZERO);
        product.setQuoteMaxSize(new BigDecimal("10000000000"));
        productRepository.save(product); // lưu vào DB

        // gửi lệnh cập nhật cấu hình sản phẩm sang Matching Engine
        PutProductCommand putProductCommand = new PutProductCommand();
        putProductCommand.setProductId(product.getId());
        putProductCommand.setBaseCurrency(product.getBaseCurrency());
        putProductCommand.setQuoteCurrency(product.getQuoteCurrency());
        producer.send(putProductCommand, null);

        return product;
    }

    // // Hủy order dựa vào orderId + productId và gửi CancelOrderCommand sang Matching Engine
    public void cancelOrder(String orderId, String productId) {
        // tạo và gửi lệnh hủy đơn hàng
        CancelOrderCommand command = new CancelOrderCommand();
        command.setProductId(productId);
        command.setOrderId(orderId);
        producer.send(command, null);
    }

    @Getter
    @Setter
    public static class PutProductRequest {
        @NotBlank
        private String baseCurrency;  // ví dụ: BTC
        @NotBlank
        private String quoteCurrency; // ví dụ: USD
    }
}