package com.gitbitex.feed;

import com.alibaba.fastjson.JSON;
import com.gitbitex.feed.message.L2SnapshotFeedMessage;
import com.gitbitex.feed.message.L2UpdateFeedMessage;
import com.gitbitex.feed.message.PongFeedMessage;
import com.gitbitex.feed.message.TickerFeedMessage;
import com.gitbitex.marketdata.entity.Ticker;
import com.gitbitex.marketdata.manager.TickerManager;
import com.gitbitex.marketdata.orderbook.L2OrderBook;
import com.gitbitex.marketdata.orderbook.L2OrderBookChange;
import com.gitbitex.marketdata.orderbook.OrderBookSnapshotManager;
import com.gitbitex.stripexecutor.StripedExecutorService;
import lombok.RequiredArgsConstructor;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;

import java.io.IOException;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListSet;

/**
 * file SessionManager này là trái tim của hệ thống WebSocket trong sàn giao dịch.
 * Nó là lớp quản lý toàn bộ các kết nối realtime (ai đang kết nối, họ subscribe kênh nào, gửi tin nào đến ai, v.v).
 *Quản lý kết nối WebSocket của người dùng (ai đang online, đang nghe channel nào).
 * Phát dữ liệu realtime (broadcast) từ backend ra frontend (như order book, trade, ticker, balance...).
 */
@Component
@Slf4j
@RequiredArgsConstructor
public class SessionManager {
    // Map lưu: tên kênh → tập các sessionId đang SUBSCRIBE kênh đó
    // Ví dụ: "BTC-USDT.level2" → [session1, session2, session3]
    private final ConcurrentHashMap<String, ConcurrentSkipListSet<String>> sessionIdsByChannel
            = new ConcurrentHashMap<>();

    // Map lưu ngược lại: sessionId → tập các kênh mà session đó đã SUBSCRIBE
    // Ví dụ: session1 → ["BTC-USDT.level2", "BTC-USDT.ticker"]
    private final ConcurrentHashMap<String, ConcurrentSkipListSet<String>> channelsBySessionId
            = new ConcurrentHashMap<>();

    // Map lưu toàn bộ WebSocketSession theo sessionId.
    // Mục đích: dễ dàng gửi tin nhắn đến session cụ thể
    private final ConcurrentHashMap<String, WebSocketSession> sessionById = new ConcurrentHashMap<>();

    // Truy cập snapshot (trạng thái hiện tại) của order book từ backend
    private final OrderBookSnapshotManager orderBookSnapshotManager;

    // Truy cập dữ liệu ticker (giá hiện tại, khối lượng giao dịch 24h, …)
    private final TickerManager tickerManager;


    // Thread pool có khả năng thực thi đồng thời nhưng vẫn đảm bảo thứ tự gửi tin
    // theo từng key (vd: sessionId hoặc productId)
    private final StripedExecutorService messageSenderExecutor =
            new StripedExecutorService(Runtime.getRuntime().availableProcessors());

    // Được gọi khi client subscribe / unsubscribe từ FeedTextWebSocketHandler.
    // SessionManager.subOrUnSub() là trung tâm điều phối các kênh realtime,
    @SneakyThrows
    public void subOrUnSub(WebSocketSession session, List<String> productIds, List<String> currencies,
                           List<String> channels, boolean isSub) {
        // Duyệt qua từng channel client gửi đến (VD: "ticker", "level2", "match", "order", "funds")
        for (String channel : channels) {
            switch (channel) {
                // =============================
                // 📊 CASE 1: Order Book depth (Level 2)
                case "level2":
                    for (String productId : productIds) {
                        // Mỗi productId sẽ có 1 channel riêng biệt, VD: BTC-USDT.level2
                        String productChannel = productId + "." + channel;

                        if (isSub) {
                            // Đăng ký channel
                            subscribeChannel(session, productChannel);
                            // Gửi snapshot L2 ban đầu ngay khi user subscribe
                            sendL2OrderBookSnapshot(session, productId);
                        } else {
                            // Khi hủy đăng ký → xóa snapshot cuối cùng đã lưu
                            String key = "LAST_L2_ORDER_BOOK:" + productId;
                            session.getAttributes().remove(key);
                            // Hủy đăng ký channel
                            unsubscribeChannel(session, productChannel);
                        }
                    }
                    break;

                // =============================
                // 💹 CASE 2: Ticker (giá và khối lượng hiện tại)
                // =============================
                case "ticker":
                    for (String productId : productIds) {
                        String productChannel = productId + "." + channel;

                        if (isSub) {
                            // Đăng ký kênh ticker
                            subscribeChannel(session, productChannel);
                            // Gửi dữ liệu ticker hiện tại ngay lập tức
                            sendTicker(session, productId);
                        } else {
                            // Hủy đăng ký ticker
                            unsubscribeChannel(session, productChannel);
                        }
                    }
                    break;
                // =============================
                // ⚡ CASE 3: Match (danh sách giao dịch khớp lệnh)
                // =============================
                case "match":
                    for (String productId : productIds) {
                        String productChannel = productId + "." + channel;
                        if (isSub) {
                            subscribeChannel(session, productChannel);
                        } else {
                            unsubscribeChannel(session, productChannel);
                        }
                    }
                    break;

                // =============================
                // 🧾 CASE 4: Order (theo dõi lệnh của người dùng hiện tại)
                // =============================
                case "order": {
                    // Mỗi người dùng chỉ được xem lệnh của chính họ.
                    String userId = getUserId(session);
                    if (userId == null) {
                        // Nếu chưa đăng nhập → bỏ qua
                        return;
                    }

                    for (String productId : productIds) {
                        // Channel cho order của user có dạng: userId.productId.order
                        // VD: 123e4567-BTC-USDT.order
                        String orderChanel = userId + "." + productId + "." + channel;
                        if (isSub) {
                            subscribeChannel(session, orderChanel);
                        } else {
                            unsubscribeChannel(session, orderChanel);
                        }
                    }
                    break;
                }
                // =============================
                // 💰 CASE 5: Funds (tài khoản / số dư người dùng)
                // =============================
                case "funds": {
                    String userId = getUserId(session);
                    if (userId == null) {
                        // Nếu user chưa đăng nhập → không cho sub
                        return;
                    }

                    // Mỗi đồng tiền (VD: BTC, USDT) sẽ có 1 channel funds riêng
                    if (currencies != null) {
                        for (String currency : currencies) {
                            String accountChannel = userId + "." + currency + "." + channel;
                            if (isSub) {
                                subscribeChannel(session, accountChannel);
                            } else {
                                unsubscribeChannel(session, accountChannel);
                            }
                        }
                    }
                    break;
                }

                default:
            }
        }
    }

    // Khi Redis hoặc Matching Engine gửi sự kiện mới → tất cả client trong channel đó nhận realtime update.
    public void broadcast(String channel, Object message) {
        Set<String> sessionIds = sessionIdsByChannel.get(channel);
        if (sessionIds == null || sessionIds.isEmpty()) {
            return;
        }

        sessionIds.forEach(sessionId -> {
            messageSenderExecutor.execute(sessionId, () -> {
                try {
                    WebSocketSession session = sessionById.get(sessionId);
                    if (session == null) {
                        return;
                    }
                    if (message instanceof L2OrderBook) {
                        doSendL2OrderBook(session, (L2OrderBook) message);
                    } else {
                        doSendJson(session, message);
                    }
                } catch (Exception e) {
                    logger.error("send error: {}", e.getMessage());
                }
            });
        });
    }

    /**
     * 🔹 Gửi snapshot (ảnh chụp toàn bộ order book) L2 cho client khi user vừa subscribe kênh "level2".
     *
     * Mỗi khi người dùng bật theo dõi order book (L2) cho 1 cặp coin (ví dụ: BTC-USDT),
     * hệ thống sẽ gửi một bản chụp toàn bộ order book hiện tại để họ có dữ liệu ban đầu để hiển thị.
     */
    private void sendL2OrderBookSnapshot(WebSocketSession session, String productId) {
        // Sử dụng StripedExecutor để gửi message theo sessionId (đảm bảo thứ tự gửi đúng từng client)
        messageSenderExecutor.execute(session.getId(), () -> {
            try {
                // Lấy snapshot L2 hiện tại từ OrderBookSnapshotManager (RAM hoặc cache)
                L2OrderBook l2OrderBook = orderBookSnapshotManager.getL2BatchOrderBook(productId);
                // Nếu có dữ liệu (không null) → gửi snapshot đó đến client
                if (l2OrderBook != null) {
                    doSendL2OrderBook(session, l2OrderBook);
                }
            } catch (Exception e) {
                // Log lỗi nếu có vấn đề khi gửi dữ liệu snapshot
                logger.error("send level2 snapshot error: {}", e.getMessage(), e);
            }
        });
    }

    /**
     * 🔸 Gửi dữ liệu order book đến client — có 2 trường hợp:
     *    1️⃣ Nếu là lần đầu gửi → gửi full snapshot (L2SnapshotFeedMessage)
     *    2️⃣ Nếu đã gửi snapshot trước đó → chỉ gửi phần thay đổi (L2UpdateFeedMessage)
     *
     * 👉 Lý do: Order book có thể cập nhật hàng trăm lần mỗi giây,
     * nên nếu luôn gửi toàn bộ dữ liệu thì sẽ rất nặng.
     * Bằng cách chỉ gửi "diff", ta giảm tải network & tăng tốc độ update.
     */
    private void doSendL2OrderBook(WebSocketSession session, L2OrderBook l2OrderBook) throws IOException {
        // Khóa định danh riêng cho snapshot của sản phẩm hiện tại trong session này
        String key = "LAST_L2_ORDER_BOOK:" + l2OrderBook.getProductId();

        // 🧩 1️⃣ Nếu user chưa từng nhận snapshot nào trước đó:
        if (!session.getAttributes().containsKey(key)) {
            // Gửi toàn bộ dữ liệu order book dạng "snapshot"
            doSendJson(session, new L2SnapshotFeedMessage(l2OrderBook));

            // Lưu snapshot này vào attribute của session để lần sau có thể so sánh (diff)
            session.getAttributes().put(key, l2OrderBook);
            return;
        }

        // 🧩 2️⃣ Nếu đã gửi snapshot trước đó → lấy snapshot cũ ra để so sánh
        L2OrderBook lastL2OrderBook = (L2OrderBook) session.getAttributes().get(key);
        // Nếu dữ liệu mới có sequence thấp hơn hoặc bằng dữ liệu cũ → bỏ qua (tránh gửi ngược thời gian)
        if (lastL2OrderBook.getSequence() >= l2OrderBook.getSequence()) {
            logger.warn("discard l2 order book, too old: last={} new={}", lastL2OrderBook.getSequence(),
                    l2OrderBook.getSequence());
            return;
        }

        // 🧩 3️⃣ Tính toán sự khác biệt (diff) giữa snapshot cũ và mới
        List<L2OrderBookChange> changes = lastL2OrderBook.diff(l2OrderBook);
        // Nếu có thay đổi → gửi message "update" thay vì "snapshot"
        if (changes != null && !changes.isEmpty()) {
            // Tạo đối tượng feed message chứa các thay đổi
            L2UpdateFeedMessage l2UpdateFeedMessage = new L2UpdateFeedMessage(l2OrderBook.getProductId(), changes);
            // Gửi message cập nhật nhỏ gọn (chỉ các giá bị thay đổi)
            doSendJson(session, l2UpdateFeedMessage);
        }
        // Cập nhật snapshot mới nhất vào session để làm chuẩn cho lần diff tiếp theo
        session.getAttributes().put(key, l2OrderBook);
    }

    /**
     * 🔹 Gửi thông tin Ticker (giá, khối lượng, biến động 24h) cho user vừa subscribe "ticker".
     *
     * Khi người dùng mở trang giao dịch của 1 cặp coin (VD: BTC-USDT),
     * frontend sẽ yêu cầu dữ liệu ticker ban đầu để hiển thị ngay (price, 24h change, volume...).
     */
    private void sendTicker(WebSocketSession session, String productId) {
        // Gửi dữ liệu bằng executor để không block luồng chính
        messageSenderExecutor.execute(session.getId(), () -> {
            try {
                // Lấy dữ liệu ticker hiện tại từ bộ nhớ
                Ticker ticker = tickerManager.getTicker(productId);

                // Nếu có ticker → gửi tới frontend
                if (ticker != null) {
                    doSendJson(session, new TickerFeedMessage(ticker));
                }
            } catch (Exception e) {
                // Log nếu gửi thất bại
                logger.error("send ticker error: {}", e.getMessage(), e);
            }
        });
    }

    /**
     * 🔹 Gửi phản hồi "pong" cho client khi client gửi "ping".
     *
     * 👉 Mục đích: kiểm tra kết nối WebSocket còn hoạt động hay không (heartbeat).
     * - Client sẽ định kỳ gửi "ping" message để giữ kết nối mở (tránh timeout).
     * - Server trả về "pong" giúp xác nhận “Tôi vẫn ở đây”.
     */
    public void sendPong(WebSocketSession session) {
        // Gửi xử lý trong executor để tránh chặn luồng chính (thread-safe & non-blocking)
        messageSenderExecutor.execute(session.getId(), () -> {
            try {
                // Tạo đối tượng phản hồi kiểu PongFeedMessage
                PongFeedMessage pongFeedMessage = new PongFeedMessage();
                pongFeedMessage.setType("pong");
                // Gửi message JSON qua WebSocket
                session.sendMessage(new TextMessage(JSON.toJSONString(pongFeedMessage)));
            } catch (Exception e) {
                // Log lỗi nếu việc gửi thất bại (thường là client đã ngắt kết nối)
                logger.error("send pong error: {}", e.getMessage());
            }
        });
    }

    /**
     * 🔸 Gửi một object JSON bất kỳ qua WebSocket.
     *
     * 👉 Hàm này là hàm tiện ích chung, được dùng khắp nơi:
     * - Gửi dữ liệu ticker, order, match, funds, level2 update...
     * - Tự động chuyển object Java thành JSON string.
     */
    private void doSendJson(WebSocketSession session, Object msg) {
        try {
            // Dùng thư viện FastJSON để chuyển object → JSON
            session.sendMessage(new TextMessage(JSON.toJSONString(msg)));
        } catch (Exception e) {
            logger.error("send websocket message error: {}", e.getMessage());
        }
    }

    /**
     * 🔹 Đăng ký (subscribe) 1 client vào 1 kênh (channel).
     *
     * 👉 Mỗi channel là một nhóm dữ liệu mà user có thể đăng ký nhận realtime:
     *    - "BTC-USDT.level2"   → order book
     *    - "BTC-USDT.ticker"   → ticker price
     *    - "userid.ETH.funds"  → số dư tài khoản user
     *
     * Khi user subscribe, ta phải lưu lại mối quan hệ:
     *    session ↔ channel
     * để khi broadcast, hệ thống biết phải gửi dữ liệu cho ai.
     */
    private void subscribeChannel(WebSocketSession session, String channel) {
        // 🧩 1️⃣ Lưu sessionId vào danh sách các session đang theo dõi kênh này
        //     → Mỗi channel có thể có hàng nghìn session (user)
        sessionIdsByChannel
                .computeIfAbsent(channel, k -> new ConcurrentSkipListSet<>()) // Nếu chưa có kênh, tạo mới
                .add(session.getId());
        // 🧩 2️⃣ Lưu lại danh sách channel mà session này đang theo dõi
        //     → Để sau này dễ unsubscribe hoặc xóa session khi client disconnect
        channelsBySessionId.computeIfAbsent(session.getId(), k -> new ConcurrentSkipListSet<>())
                .add(channel);

        // 🧩 3️⃣ Lưu session thực tế (đối tượng WebSocketSession) vào map
        //     → Dùng khi cần gửi message cho user này
        sessionById.put(session.getId(), session);
    }

    /**
     * 🔹 Hàm hủy đăng ký (unsubscribe) 1 session khỏi 1 kênh cụ thể.
     *
     * 👉 Khi client gửi lệnh "unsubscribe", hoặc khi tab đó đóng,
     *    ta cần gỡ bỏ session ra khỏi danh sách channel tương ứng
     *    để server không gửi dữ liệu realtime nữa (tránh lãng phí tài nguyên).
     */
    public void unsubscribeChannel(WebSocketSession session, String channel) {
        // 🧩 1️⃣ Xóa sessionId khỏi danh sách những người đang theo dõi channel này.
        if (sessionIdsByChannel.containsKey(channel)) {
            sessionIdsByChannel.get(channel).remove(session.getId());
        }
        // 🧩 2️⃣ Đồng thời, xóa channel này khỏi danh sách các kênh mà session đang theo dõi.
        // computeIfPresent: chỉ chạy nếu sessionId có tồn tại trong map.
        channelsBySessionId.computeIfPresent(session.getId(), (k, v) -> {
            v.remove(channel); // xóa channel đó khỏi danh sách
            return v;          // trả lại danh sách sau khi xóa
        });
    }

    /**
     * 🔸 Hàm xóa hoàn toàn 1 session (khi client đóng kết nối WebSocket).
     *
     * 👉 Được gọi trong `FeedTextWebSocketHandler.afterConnectionClosed()`.
     *    Khi user tắt tab, mất mạng, hoặc ngắt kết nối:
     *    - Xóa session khỏi tất cả các channel mà nó đang theo dõi.
     *    - Dọn sạch các map để tránh memory leak.
     */
    public void removeSession(WebSocketSession session) {
        // 🧩 1️⃣ Lấy ra danh sách tất cả channel mà session này đang theo dõi.
        ConcurrentSkipListSet<String> channels = channelsBySessionId.remove(session.getId());
        if (channels != null) {
            // 🧩 2️⃣ Với mỗi channel đó, gỡ sessionId khỏi danh sách người theo dõi channel
            for (String channel : channels) {
                ConcurrentSkipListSet<String> sessionIds = sessionIdsByChannel.get(channel);
                if (sessionIds != null) {
                    // 🧩 3️⃣ Xóa luôn session khỏi map lưu session thực tế.
                    sessionIds.remove(session.getId());
                }
            }
        }
        sessionById.remove(session.getId());
    }

    /**
     * 🔹 Lấy userId của session hiện tại.
     *
     * 👉 Trong quá trình bắt tay WebSocket (AuthHandshakeInterceptor),
     *    nếu accessToken hợp lệ thì server gắn thêm thuộc tính:
     *    "CURRENT_USER_ID" → userId
     *
     *    Từ đó, ta có thể biết session nào thuộc về user nào.
     */
    public String getUserId(WebSocketSession session) {
        // Nếu có giá trị thì trả về dạng chuỗi, nếu không thì null.
        Object val = session.getAttributes().get("CURRENT_USER_ID");
        return val != null ? val.toString() : null;
    }

}
