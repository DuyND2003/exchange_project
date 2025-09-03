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

/*
SessionManager là trung tâm quản lý kết nối WebSocket giữa server và các client.
Quản lý session của từng client (ai đang online).
Quản lý subscription channel (mỗi client đăng ký theo dõi kênh nào: order, funds, ticker, level2…).
Gửi dữ liệu broadcast (một sự kiện từ backend → đẩy đến tất cả client đã sub kênh đó).
Gửi dữ liệu đồng bộ/snapshot ban đầu khi client mới sub.
Gửi dữ liệu incremental update khi có thay đổi.
Tóm gọn: Nó giống như hub quản lý đăng ký & phân phối message realtime cho client qua WebSocket.
 */
@Component
@Slf4j
@RequiredArgsConstructor
public class SessionManager {
    // Map: channel -> tập hợp các sessionId đang subscribe kênh đó
    private final ConcurrentHashMap<String, ConcurrentSkipListSet<String>> sessionIdsByChannel
            = new ConcurrentHashMap<>();

    // Map: sessionId -> tập hợp các channel mà session đó đang subscribe
    private final ConcurrentHashMap<String, ConcurrentSkipListSet<String>> channelsBySessionId
            = new ConcurrentHashMap<>();

    // Map: sessionId -> chính WebSocketSession (dùng để gửi message về client)
    private final ConcurrentHashMap<String, WebSocketSession> sessionById = new ConcurrentHashMap<>();

    // Quản lý snapshot OrderBook (Level 2, Level 3...)
    private final OrderBookSnapshotManager orderBookSnapshotManager;

    // Quản lý dữ liệu ticker (giá, volume, thay đổi 24h...)
    private final TickerManager tickerManager;

    // Executor đặc biệt: đảm bảo message gửi cho cùng một session
    // luôn theo thứ tự (striped theo sessionId)
    private final StripedExecutorService messageSenderExecutor =
            new StripedExecutorService(Runtime.getRuntime().availableProcessors());

    /*
    Hàm này quyết định client WebSocket sẽ nghe những kênh nào.
    Có 5 loại kênh chính:
    level2 → sổ lệnh (order book depth).
    ticker → giá 24h, 30d, volume.
    match → luồng giao dịch khớp (trade).
    order → theo dõi order cá nhân của user.
    funds → số dư tài khoản user.
    Khi subscribe: thêm session vào map kênh + gửi snapshot ban đầu.
    Khi unsubscribe: xóa session khỏi kênh + cleanup cache.
     */
    @SneakyThrows
    public void subOrUnSub(WebSocketSession session,
                           List<String> productIds,   // danh sách sản phẩm (BTC-USD, ETH-USD...)
                           List<String> currencies,   // danh sách loại tiền (BTC, USD...)
                           List<String> channels,     // danh sách kênh muốn sub/unsub
                           boolean isSub) {           // true = subscribe, false = unsubscribe
        for (String channel : channels) {  // duyệt từng kênh client yêu cầu
            switch (channel) {
                // ----- 1. Kênh depth order book (level2) -----
                case "level2":
                    for (String productId : productIds) {
                        String productChannel = productId + "." + channel;

                        if (isSub) {
                            // đăng ký kênh "BTC-USD.level2"
                            subscribeChannel(session, productChannel);
                            // gửi snapshot order book ban đầu cho client
                            sendL2OrderBookSnapshot(session, productId);
                        } else {
                            // khi hủy đăng ký thì xóa snapshot cũ đi
                            String key = "LAST_L2_ORDER_BOOK:" + productId;
                            session.getAttributes().remove(key);
                            unsubscribeChannel(session, productChannel);
                        }
                    }
                    break;

                // ----- 2. Kênh ticker (giá 24h) -----
                case "ticker":
                    for (String productId : productIds) {
                        String productChannel = productId + "." + channel;

                        if (isSub) {
                            subscribeChannel(session, productChannel);
                            // gửi ticker hiện tại ngay khi sub
                            sendTicker(session, productId);
                        } else {
                            unsubscribeChannel(session, productChannel);
                        }
                    }
                    break;

                // ----- 3. Kênh match (giao dịch khớp lệnh) -----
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

                // ----- 4. Kênh order cá nhân (theo user) -----
                case "order": {
                    String userId = getUserId(session);
                    if (userId == null) {
                        return; // nếu chưa đăng nhập thì bỏ qua
                    }

                    for (String productId : productIds) {
                        String orderChannel = userId + "." + productId + "." + channel;
                        if (isSub) {
                            subscribeChannel(session, orderChannel);
                        } else {
                            unsubscribeChannel(session, orderChannel);
                        }
                    }
                    break;
                }

                // ----- 5. Kênh funds (số dư tài khoản) -----
                case "funds": {
                    String userId = getUserId(session);
                    if (userId == null) {
                        return;
                    }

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

                // ----- 6. Default: không xử lý -----
                default:
            }
        }
    }
    /*
    Hàm broadcast() chính là trung tâm phân phối dữ liệu real-time:
    Nhận message từ backend (Kafka/Redis).
    Xác định những client nào quan tâm (đang subscribe channel).
    Gửi message đúng loại (order book đặc biệt, các feed khác gửi JSON).
    Dùng StripedExecutor để giữ thứ tự gửi ổn định cho từng session.
     */
    public void broadcast(String channel, Object message) {
        // Lấy danh sách các sessionId đang subscribe channel này
        Set<String> sessionIds = sessionIdsByChannel.get(channel);
        if (sessionIds == null || sessionIds.isEmpty()) {
            return; // không có client nào -> thoát luôn
        }

        // Gửi message tới từng client
        sessionIds.forEach(sessionId -> {
            // Dùng StripedExecutor để đảm bảo message của cùng một sessionId
            // được xử lý theo thứ tự, không bị race-condition
            messageSenderExecutor.execute(sessionId, () -> {
                try {
                    // Lấy WebSocketSession thực tế của client
                    WebSocketSession session = sessionById.get(sessionId);
                    if (session == null) {
                        return; // session có thể đã đóng
                    }

                    // Nếu message là order book -> xử lý đặc biệt
                    if (message instanceof L2OrderBook) {
                        doSendL2OrderBook(session, (L2OrderBook) message);
                    } else {
                        // Các loại message khác -> gửi JSON trực tiếp
                        doSendJson(session, message);
                    }
                } catch (Exception e) {
                    logger.error("send error: {}", e.getMessage());
                }
            });
        });
    }

    /*
    Hàm này chịu trách nhiệm gửi toàn bộ ảnh chụp ban đầu của sổ lệnh (L2) cho client ngay khi subscribe,
    đảm bảo dữ liệu gốc + các update sau đó luôn chính xác và theo thứ tự.
     */
    private void sendL2OrderBookSnapshot(WebSocketSession session, String productId) {
        // Dùng StripedExecutor để đảm bảo mọi message gửi tới cùng một session
        // sẽ được xếp hàng và xử lý theo thứ tự.
        messageSenderExecutor.execute(session.getId(), () -> {
            try {
                // Lấy snapshot L2 Order Book hiện tại của cặp product (ví dụ BTC-USD)
                L2OrderBook l2OrderBook = orderBookSnapshotManager.getL2BatchOrderBook(productId);

                // Nếu có dữ liệu snapshot thì gửi cho client
                if (l2OrderBook != null) {
                    doSendL2OrderBook(session, l2OrderBook);
                }
            } catch (Exception e) {
                // Log lại nếu có lỗi
                logger.error("send level2 snapshot error: {}", e.getMessage(), e);
            }
        });
    }


    /**
     * Gửi dữ liệu L2 OrderBook (sổ lệnh cấp 2) cho client qua WebSocket.
     * Cơ chế: lần đầu gửi toàn bộ snapshot, các lần sau chỉ gửi delta update (diff).
     */
    private void doSendL2OrderBook(WebSocketSession session, L2OrderBook l2OrderBook) throws IOException {
        // Key lưu trữ snapshot cuối cùng của product này trong session
        String key = "LAST_L2_ORDER_BOOK:" + l2OrderBook.getProductId();

        // Nếu client chưa có snapshot trước đó -> gửi full snapshot
        if (!session.getAttributes().containsKey(key)) {
            doSendJson(session, new L2SnapshotFeedMessage(l2OrderBook)); // gửi toàn bộ sổ lệnh
            session.getAttributes().put(key, l2OrderBook);              // lưu snapshot để so sánh lần sau
            return;
        }

        // Lấy snapshot trước đó để so sánh
        L2OrderBook lastL2OrderBook = (L2OrderBook) session.getAttributes().get(key);

        // Nếu dữ liệu mới không mới hơn snapshot cũ (sequence nhỏ hơn hoặc bằng) -> bỏ qua
        if (lastL2OrderBook.getSequence() >= l2OrderBook.getSequence()) {
            logger.warn("discard l2 order book, too old: last={} new={}",
                    lastL2OrderBook.getSequence(), l2OrderBook.getSequence());
            return;
        }

        // Tính toán sự khác biệt (diff) giữa snapshot cũ và mới
        List<L2OrderBookChange> changes = lastL2OrderBook.diff(l2OrderBook);

        // Nếu có thay đổi thì gửi delta update cho client
        if (changes != null && !changes.isEmpty()) {
            L2UpdateFeedMessage l2UpdateFeedMessage = new L2UpdateFeedMessage(l2OrderBook.getProductId(), changes);
            doSendJson(session, l2UpdateFeedMessage); // gửi chỉ phần thay đổi
        }

        // Cập nhật snapshot mới nhất vào session để làm mốc cho lần tiếp theo
        session.getAttributes().put(key, l2OrderBook);
    }

    private void sendTicker(WebSocketSession session, String productId) {
        messageSenderExecutor.execute(session.getId(), () -> {
            try {
                Ticker ticker = tickerManager.getTicker(productId);
                if (ticker != null) {
                    doSendJson(session, new TickerFeedMessage(ticker));
                }
            } catch (Exception e) {
                logger.error("send ticker error: {}", e.getMessage(), e);
            }
        });
    }

    public void sendPong(WebSocketSession session) {
        messageSenderExecutor.execute(session.getId(), () -> {
            try {
                PongFeedMessage pongFeedMessage = new PongFeedMessage();
                pongFeedMessage.setType("pong");
                session.sendMessage(new TextMessage(JSON.toJSONString(pongFeedMessage)));
            } catch (Exception e) {
                logger.error("send pong error: {}", e.getMessage());
            }
        });
    }

    private void doSendJson(WebSocketSession session, Object msg) {
        try {
            session.sendMessage(new TextMessage(JSON.toJSONString(msg)));
        } catch (Exception e) {
            logger.error("send websocket message error: {}", e.getMessage());
        }
    }

    private void subscribeChannel(WebSocketSession session, String channel) {
        sessionIdsByChannel
                .computeIfAbsent(channel, k -> new ConcurrentSkipListSet<>())
                .add(session.getId());
        channelsBySessionId.computeIfAbsent(session.getId(), k -> new ConcurrentSkipListSet<>())
                .add(channel);
        sessionById.put(session.getId(), session);
    }

    public void unsubscribeChannel(WebSocketSession session, String channel) {
        if (sessionIdsByChannel.containsKey(channel)) {
            sessionIdsByChannel.get(channel).remove(session.getId());
        }
        channelsBySessionId.computeIfPresent(session.getId(), (k, v) -> {
            v.remove(channel);
            return v;
        });
    }

    public void removeSession(WebSocketSession session) {
        ConcurrentSkipListSet<String> channels = channelsBySessionId.remove(session.getId());
        if (channels != null) {
            for (String channel : channels) {
                ConcurrentSkipListSet<String> sessionIds = sessionIdsByChannel.get(channel);
                if (sessionIds != null) {
                    sessionIds.remove(session.getId());
                }
            }
        }
        sessionById.remove(session.getId());
    }

    public String getUserId(WebSocketSession session) {
        Object val = session.getAttributes().get("CURRENT_USER_ID");
        return val != null ? val.toString() : null;
    }

}
