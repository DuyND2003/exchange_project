package com.gitbitex.demo;

import com.alibaba.fastjson.JSON;
import com.gitbitex.AppProperties;
import com.gitbitex.marketdata.entity.User;
import com.gitbitex.openapi.controller.AdminController;
import com.gitbitex.openapi.controller.AdminController.PutProductRequest;
import com.gitbitex.openapi.controller.OrderController;
import com.gitbitex.openapi.model.PlaceOrderRequest;
import com.google.common.util.concurrent.RateLimiter;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import org.java_websocket.drafts.Draft_6455;
import org.java_websocket.enums.ReadyState;
import org.java_websocket.handshake.ServerHandshake;
import org.springframework.stereotype.Component;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * CoinbaseTrader:
 * - Vai trò: Mô phỏng một trader kết nối với Coinbase WebSocket feed.
 * - Nhiệm vụ chính:
 *    + Tạo user test, tạo sản phẩm BTC-USDT, nạp tiền cho user này.
 *    + Mở kết nối WebSocket tới Coinbase để subscribe kênh full orderbook.
 *    + Nhận message từ Coinbase và biến thành lệnh đặt/hủy trong hệ thống nội bộ.
 *    + Định kỳ sinh lệnh test ngẫu nhiên để thử Matching Engine.
 * - Tích hợp: sử dụng AdminController để tạo user, nạp tiền, hủy lệnh;
 *             sử dụng OrderController để place order vào hệ thống.
 */
@Component
@Slf4j
@RequiredArgsConstructor
public class CoinbaseTrader {
    private static final RateLimiter rateLimiter = RateLimiter.create(10); // giới hạn tần suất xử lý message
    private final OrderController orderController;
    private final ExecutorService executor = Executors.newFixedThreadPool(1); // thread pool xử lý message từ WS
    private final ScheduledExecutorService scheduledExecutor = Executors.newScheduledThreadPool(1); // thread pool chạy định kỳ
    private final AppProperties appProperties;
    private final AdminController adminController;

    // Khởi tạo môi trường demo:
    // - tạo user test
    // - tạo cặp BTC-USDT
    // - nạp tiền vào 2 tài khoản BTC/USDT
    // - kết nối tới WebSocket feed Coinbase
    // - chạy task định kỳ để test order và ping WS
    @PostConstruct
    public void init() throws URISyntaxException {
        logger.info("start");

        // tạo user test
        User user = adminController.createUser("test@test.com", "12345678");

        // tạo cặp BTC-USDT
        PutProductRequest putProductRequest = new PutProductRequest();
        putProductRequest.setBaseCurrency("BTC");
        putProductRequest.setQuoteCurrency("USDT");
        adminController.saveProduct(putProductRequest);

        // nạp số dư lớn cho BTC và USDT để test
        adminController.deposit(user.getId(), "BTC", "100000000000");
        adminController.deposit(user.getId(), "USDT", "100000000000");

        // khởi tạo WebSocket client Coinbase
        MyClient client = new MyClient(new URI("wss://ws-feed.exchange.coinbase.com"), user);

        // Task định kỳ chạy mỗi giây:
    // - Gọi test(user) để sinh lệnh giả (BUY/SELL ngẫu nhiên).
    // - (Do có lệnh "if (true) return", phần kiểm tra WS bên dưới hiện bị vô hiệu hóa.)
            // - Nếu bỏ "return" này thì:
    //   + Kiểm tra trạng thái WebSocket client:
    //       * Nếu chưa kết nối -> connectBlocking()
    //       * Nếu đang đóng/đang đóng dở -> reconnectBlocking()
    //   + Nếu đã kết nối -> gửi ping() để giữ kết nối sống.
    // - Tóm lại: đoạn này vừa dùng để giả lập order, vừa dùng để đảm bảo WS luôn duy trì kết nối.
        scheduledExecutor.scheduleAtFixedRate(() -> {
            try {
//                    test(user); // sinh order ngẫu nhiên

//                        if (true) {
//                            return; // hardcoded: khiến code bên dưới không chạy
//                        }

                // kiểm tra tình trạng kết nối WebSocket
                if (!client.isOpen()) {
                    try {
                        if (client.getReadyState().equals(ReadyState.NOT_YET_CONNECTED)) {
                            logger.info("connecting...: {}", client.getURI());
                            client.connectBlocking(); // kết nối lần đầu
                        } else if (client.getReadyState().equals(ReadyState.CLOSING)
                                || client.getReadyState().equals(ReadyState.CLOSED)) {
                            logger.info("reconnecting...: {}", client.getURI());
                            client.reconnectBlocking(); // reconnect nếu bị đóng
                        }
                    } catch (Exception e) {
                        logger.error("ws error ", e);
                    }
                } else {
                    client.sendPing(); // vẫn kết nối -> gửi ping giữ alive
                }
            } catch (Exception e) {
                logger.error("send ping error: {}", e.getMessage(), e);
            }
        }, 0, 200, TimeUnit.MILLISECONDS);
    }

    // Dọn dẹp resource khi bean bị destroy: đóng thread pool executor
    @PreDestroy
    public void destroy() {
        executor.shutdown();
        scheduledExecutor.shutdown();
    }

    // Sinh ngẫu nhiên một lệnh limit BUY/SELL cho BTC-USDT và gửi vào hệ thống qua OrderController
    public void test(User user) {
        PlaceOrderRequest order = new PlaceOrderRequest();
        order.setProductId("BTC-USDT");
        order.setClientOid(UUID.randomUUID().toString());
        order.setPrice(String.valueOf(new Random().nextInt(10) + 1));
        order.setSize(String.valueOf(new Random().nextInt(10) + 1));
        order.setFunds(String.valueOf(new Random().nextInt(10) + 1));
        order.setSide(new Random().nextBoolean() ? "BUY" : "SELL");
        order.setType("limit");
        orderController.placeOrder(order, user);
    }

    @Getter
    @Setter
    public static class ChannelMessage {
        private String type;
        private String product_id;
        private long tradeId;
        private long sequence;
        private String taker_order_id;
        private String maker_order_id;
        private String time;
        private String size;
        private String price;
        private String side;
        private String orderId;
        private String remaining_size;
        private String funds;
        private String order_type;
        private String reason;
    }

    // WebSocket client: subscribe feed Coinbase, parse message và chuyển thành lệnh đặt/hủy trong hệ thống
    public class MyClient extends org.java_websocket.client.WebSocketClient {
        private final User user;

        // Khởi tạo WS client với timeout 1000ms và “gắn” user thực thi lệnh
        public MyClient(URI serverUri, User user) {
            super(serverUri, new Draft_6455(), null, 1000);
            this.user = user;
        }

        // Khi mở kết nối: subscribe kênh "full" cho BTC-USD (định dạng symbol theo Coinbase)
       // Gửi payload subscribe đến Coinbase:
        //product_ids: ["BTC-USD"] (lưu ý: ký hiệu của Coinbase là BTC-USD, khác với nội bộ là BTC-USDT).
        //channels: ["full"]: nhận full event: received, open, match, done,
        @Override
        public void onOpen(ServerHandshake serverHandshake) {
            logger.info("open");
            send("{\"type\":\"subscribe\",\"product_ids\":[\"BTC-USD\"],\"channels\":[\"full\"],\"token\":\"\"}");
        }

        // Nhận message: throttle bằng rateLimiter, parse JSON, map thành place/cancel order và gửi đi nền
        @Override
        public void onMessage(String s) {
            if (!rateLimiter.tryAcquire()) return;

            executor.execute(() -> {
                try {ChannelMessage message = JSON.parseObject(s, ChannelMessage.class);

                    // Chuyển productId sàn ngoài về productId nội bộ (ví dụ thêm hậu tố 'T' -> "BTC-USDT")
                    // NOTE: "message.getProduct_id() + 'T'" là quy ước tạm; chỉnh lại nếu mapping symbol thay đổi
                    String productId = message.getProduct_id() + "T";

                    switch (message.getType()) {
                        case "received":
                            if (message.getPrice() != null) {
                                PlaceOrderRequest order = new PlaceOrderRequest();
                                order.setProductId(productId);
                                order.setClientOid(UUID.randomUUID().toString());
                                order.setPrice(message.getPrice());
                                order.setSize(message.getSize());
                                order.setFunds(message.getFunds());
                                order.setSide(message.getSide().toLowerCase());
                                order.setType("limit");
                                orderController.placeOrder(order, user);
                            }
                            break;
                        case "done":
                            adminController.cancelOrder(message.getOrderId(), productId);
                            break;
                        default:
                            // ignore các loại message không xử lý
                    }
                } catch (Exception e) {
                    logger.error("error: {}", e.getMessage(), e);
                }
            });
        }

        // Log khi WS đóng kết nối
        @Override
        public void onClose(int code, String reason, boolean remote) {
            logger.info("connection closed: {} - {}", code, reason);
        }

        // Log khi WS gặp lỗi
        @Override
        public void onError(Exception e) {
            logger.error("error", e);
        }
    }
}
