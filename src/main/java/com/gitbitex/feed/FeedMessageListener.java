package com.gitbitex.feed;

import com.alibaba.fastjson.JSON;
import com.gitbitex.feed.message.*;
import com.gitbitex.marketdata.entity.Candle;
import com.gitbitex.marketdata.orderbook.L2OrderBook;
import com.gitbitex.matchingengine.Account;
import com.gitbitex.matchingengine.Order;
import com.gitbitex.matchingengine.Trade;
import com.gitbitex.matchingengine.message.*;
import com.gitbitex.stripexecutor.StripedExecutorService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;
import org.springframework.stereotype.Component;

import javax.annotation.PostConstruct;

/**
 * File FeedMessageListener đóng vai trò là “cầu nối giữa Redis và WebSocket client”
 * nơi nhận các sự kiện real-time do Matching Engine hoặc các service backend khác publish lên Redis Pub/Sub
 * sau đó chuyển đổi thành message đúng định dạng (FeedMessage) rồi broadcast cho các client WebSocket đang subscribe.
 * Nói cách khác: Redis → FeedMessageListener → SessionManager → WebSocket client.
 */
@Component
@Slf4j
@RequiredArgsConstructor
public class FeedMessageListener {
    private final RedissonClient redissonClient; //  // Kết nối đến Redis (qua Redisson)
    // // Quản lý toàn bộ WebSocket session (đăng ký, hủy đăng ký, gửi message...)
    private final SessionManager sessionManager;
    //  // Dùng thread pool đặc biệt — xử lý song song nhưng đảm bảo tuần tự theo "key" (vd: userId hoặc productId)
    private final StripedExecutorService callbackExecutor =
            new StripedExecutorService(Runtime.getRuntime().availableProcessors());

    // // Hàm này tự chạy khi Bean được khởi tạo (sau khi dependency injection hoàn tất)
    @PostConstruct
    public void run() {
        // -------------------------- LẮNG NGHE KÊNH "order" --------------------------
        redissonClient.getTopic("order", StringCodec.INSTANCE).addListener(String.class, (c, msg) -> {
            // Parse message JSON từ Redis thành object OrderMessage
            OrderMessage orderMessage = JSON.parseObject(msg, OrderMessage.class);
            // Sử dụng executor để đảm bảo mỗi user xử lý tuần tự theo userId
            callbackExecutor.execute(orderMessage.getOrder().getUserId(), () -> {
                // Xác định channel riêng cho user và sản phẩm, vd: user123.BTC-USDT.orde
                String channel = orderMessage.getOrder().getUserId() + "." + orderMessage.getOrder().getProductId() + ".order";
                // // Broadcast dữ liệu order đến tất cả WebSocket client đang subscribe kênh đó
                sessionManager.broadcast(channel, orderFeedMessage(orderMessage));
            });
        });

        // -------------------------- LẮNG NGHE KÊNH "account" --------------------------
        redissonClient.getTopic("account", StringCodec.INSTANCE).addListener(String.class, (c, msg) -> {
            AccountMessage accountMessage = JSON.parseObject(msg, AccountMessage.class);
            callbackExecutor.execute(accountMessage.getAccount().getUserId(), () -> {
                String channel = accountMessage.getAccount().getUserId() + "." + accountMessage.getAccount().getCurrency() + ".funds";
                // Gửi cập nhật balance (available, hold...) cho client
                sessionManager.broadcast(channel, accountFeedMessage(accountMessage));
            });
        });

        // -------------------------- LẮNG NGHE KÊNH "trade" --------------------------
        redissonClient.getTopic("trade", StringCodec.INSTANCE).addListener(String.class, (c, msg) -> {
            TradeMessage tradeMessage = JSON.parseObject(msg, TradeMessage.class);
            // Kênh công khai, ví dụ: BTC-USDT.match
            String channel = tradeMessage.getTrade().getProductId() + ".match";
            sessionManager.broadcast(channel, matchMessage(tradeMessage));
        });

        // -------------------------- LẮNG NGHE KÊNH "ticker" --------------------------
        redissonClient.getTopic("ticker", StringCodec.INSTANCE).addListener(String.class, (c, msg) -> {
            TickerMessage tickerMessage = JSON.parseObject(msg, TickerMessage.class);
            callbackExecutor.execute(tickerMessage.getProductId(), () -> {
                // Kênh: BTC-USDT.ticker (gửi giá real-time 24h)
                String channel = tickerMessage.getProductId() + ".ticker";
                sessionManager.broadcast(channel, tickerFeedMessage(tickerMessage));
            });
        });

        // -------------------------- LẮNG NGHE KÊNH "candle" (OHLCV) --------------------------
        redissonClient.getTopic("candle", StringCodec.INSTANCE).addListener(String.class, (c, msg) -> {
            callbackExecutor.execute(() -> {
                Candle candle = JSON.parseObject(msg, Candle.class);
                // Channel theo khung thời gian, vd: BTC-USDT.candle_60
                String channel = candle.getProductId() + ".candle_" + candle.getGranularity() * 60;
                sessionManager.broadcast(channel, (candleMessage(candle)));
            });
        });

        // -------------------------- LẮNG NGHE KÊNH "l2_batch" (Sổ lệnh level 2) --------------------------
        redissonClient.getTopic("l2_batch", StringCodec.INSTANCE).addListener(String.class, (c, msg) -> {
            L2OrderBook l2OrderBook = JSON.parseObject(msg, L2OrderBook.class);
            callbackExecutor.execute(l2OrderBook.getProductId(), () -> {
                String channel = l2OrderBook.getProductId() + ".level2";
                sessionManager.broadcast(channel, l2OrderBook);
            });
        });
        // -------------------------- LẮNG NGHE KÊNH "orderBookLog" (Nhật ký sổ lệnh chi tiết) --------------------------
        /**
         * Kênh này chính là Redis Pub/Sub channel, nơi mà Matching Engine (engine khớp lệnh) sẽ publish nhật ký (log) chi tiết về sổ lệnh (order book) mỗi khi:
         * Một lệnh mới được nhận → ORDER_RECEIVED
         * Một lệnh được ghi vào sổ lệnh → ORDER_OPEN
         * Một lệnh bị hoàn tất hoặc hủy → ORDER_DONE
         */
        redissonClient.getTopic("orderBookLog", StringCodec.INSTANCE).addListener(String.class, (c, msg) -> {
            OrderBookMessage message = JSON.parseObject(msg, OrderBookMessage.class);
            callbackExecutor.execute(message.getProductId(), () -> {
                switch (message.getType()) {
                    // Phân loại message: RECEIVED / OPEN / DONE
                    case ORDER_RECEIVED:
                        OrderReceivedMessage orderReceivedMessage = JSON.parseObject(msg, OrderReceivedMessage.class);
                        sessionManager.broadcast(orderReceivedMessage.getProductId() + ".full",
                                (orderReceivedMessage(orderReceivedMessage)));
                        break;
                    case ORDER_OPEN:
                        OrderOpenMessage orderOpenMessage = JSON.parseObject(msg, OrderOpenMessage.class);
                        sessionManager.broadcast(orderOpenMessage.getProductId() + ".full",
                                (orderOpenMessage(orderOpenMessage)));
                        break;
                    case ORDER_DONE:
                        OrderDoneMessage orderDoneMessage = JSON.parseObject(msg, OrderDoneMessage.class);
                        sessionManager.broadcast(orderDoneMessage.getProductId() + ".full",
                                (orderDoneMessage(orderDoneMessage)));
                        break;
                    default:
                }
            });
        });
    }

    // -------------------------- HÀM CHUYỂN ĐỔI MESSAGE (Redis → FeedMessage) --------------------------
    // Nhận ORDER_RECEIVED -> Format gửi cho client
    private OrderReceivedFeedMessage orderReceivedMessage(OrderReceivedMessage log) {
        OrderReceivedFeedMessage message = new OrderReceivedFeedMessage();
        message.setProductId(log.getProductId());
        message.setTime(log.getTime().toInstant().toString());
        message.setSequence(log.getSequence());
        message.setOrderId(log.getOrderId());
        message.setSize(log.getSize().stripTrailingZeros().toPlainString());
        message.setPrice(log.getPrice() != null ? log.getPrice().stripTrailingZeros().toPlainString() : null);
        message.setFunds(log.getFunds() != null ? log.getFunds().stripTrailingZeros().toPlainString() : null);
        message.setSide(log.getSide().name().toUpperCase());
        message.setOrderType(log.getType().name().toUpperCase());
        return message;
    }

    // Nhận TRADE -> Format match result
    private OrderMatchFeedMessage matchMessage(TradeMessage tradeMessage) {
        Trade trade = tradeMessage.getTrade();
        OrderMatchFeedMessage message = new OrderMatchFeedMessage();
        message.setTradeId(trade.getSequence());
        message.setSequence(trade.getSequence());
        message.setTakerOrderId(trade.getTakerOrderId());
        message.setMakerOrderId(trade.getMakerOrderId());
        message.setTime(trade.getTime().toInstant().toString());
        message.setProductId(trade.getProductId());
        message.setSize(trade.getSize().stripTrailingZeros().toPlainString());
        message.setPrice(trade.getPrice().stripTrailingZeros().toPlainString());
        message.setSide(trade.getSide().name().toLowerCase());
        return message;
    }

    // Nhận ORDER_OPEN -> thông báo khi lệnh được ghi vào sổ lệnh
    private OrderOpenFeedMessage orderOpenMessage(OrderOpenMessage log) {
        OrderOpenFeedMessage message = new OrderOpenFeedMessage();
        message.setSequence(log.getSequence());
        message.setTime(log.getTime().toInstant().toString());
        message.setProductId(log.getProductId());
        message.setPrice(log.getPrice().stripTrailingZeros().toPlainString());
        message.setSide(log.getSide().name().toLowerCase());
        message.setRemainingSize(log.getRemainingSize().toPlainString());
        return message;
    }

    // Nhận ORDER_DONE -> thông báo khi lệnh hoàn tất hoặc bị hủy
    private OrderDoneFeedMessage orderDoneMessage(OrderDoneMessage log) {
        OrderDoneFeedMessage message = new OrderDoneFeedMessage();
        message.setSequence(log.getSequence());
        message.setTime(log.getTime().toInstant().toString());
        message.setProductId(log.getProductId());
        if (log.getPrice() != null) {
            message.setPrice(log.getPrice().stripTrailingZeros().toPlainString());
        }
        message.setSide(log.getSide().name().toLowerCase());
        //message.setReason(log.getDoneReason().name().toUpperCase());
        if (log.getRemainingSize() != null) {
            message.setRemainingSize(log.getRemainingSize().stripTrailingZeros().toPlainString());
        }
        return message;
    }

    // Chuyển đổi Candle (OHLCV) sang feed message
    private CandleFeedMessage candleMessage(Candle candle) {
        CandleFeedMessage message = new CandleFeedMessage();
        message.setProductId(candle.getProductId());
        message.setGranularity(candle.getGranularity());
        message.setTime(candle.getTime());
        message.setOpen(candle.getOpen().stripTrailingZeros().toPlainString());
        message.setClose(candle.getClose().stripTrailingZeros().toPlainString());
        message.setHigh(candle.getHigh().stripTrailingZeros().toPlainString());
        message.setLow(candle.getLow().stripTrailingZeros().toPlainString());
        message.setVolume(candle.getVolume().stripTrailingZeros().toPlainString());
        return message;
    }

    // Chuyển đổi ORDER message cho user
    private OrderFeedMessage orderFeedMessage(OrderMessage orderMessage) {
        Order order = orderMessage.getOrder();
        OrderFeedMessage message = new OrderFeedMessage();
        message.setUserId(order.getUserId());
        message.setProductId(order.getProductId());
        message.setId(order.getId());
        message.setPrice(order.getPrice().stripTrailingZeros().toPlainString());
        message.setSize(order.getSize().stripTrailingZeros().toPlainString());
        message.setFunds(order.getFunds().stripTrailingZeros().toPlainString());
        message.setSide(order.getSide().name().toLowerCase());
        message.setOrderType(order.getType().name().toLowerCase());
        message.setCreatedAt(order.getTime().toInstant().toString());
        //message.setFillFees(
        //       order.getFillFees() != null ? order.getFillFees().stripTrailingZeros().toPlainString() : "0");
        message.setFilledSize(order.getSize().subtract(order.getRemainingSize()).stripTrailingZeros().toPlainString());
        message.setExecutedValue(order.getFunds().subtract(order.getRemainingFunds()).stripTrailingZeros().toPlainString());
        message.setStatus(order.getStatus().name().toLowerCase());
        return message;
    }

    // Chuyển đổi ACCOUNT message
    private AccountFeedMessage accountFeedMessage(AccountMessage accountMessage) {
        Account account = accountMessage.getAccount();
        AccountFeedMessage accountFeedMessage = new AccountFeedMessage();
        accountFeedMessage.setUserId(account.getUserId());
        accountFeedMessage.setCurrencyCode(account.getCurrency());
        accountFeedMessage.setAvailable(account.getAvailable().stripTrailingZeros().toPlainString());
        accountFeedMessage.setHold(account.getHold().stripTrailingZeros().toPlainString());
        return accountFeedMessage;
    }

    // Chuyển đổi TICKER message
    private TickerFeedMessage tickerFeedMessage(TickerMessage ticker) {
        TickerFeedMessage tickerFeedMessage = new TickerFeedMessage();
        tickerFeedMessage.setProductId(ticker.getProductId());
        tickerFeedMessage.setTradeId(ticker.getTradeId());
        tickerFeedMessage.setSequence(ticker.getSequence());
        tickerFeedMessage.setTime(ticker.getTime().toInstant().toString());
        tickerFeedMessage.setPrice(ticker.getPrice().stripTrailingZeros().toPlainString());
        tickerFeedMessage.setSide(ticker.getSide().name().toLowerCase());
        tickerFeedMessage.setLastSize(ticker.getLastSize().stripTrailingZeros().toPlainString());
        tickerFeedMessage.setClose24h(ticker.getClose24h().stripTrailingZeros().toPlainString());
        tickerFeedMessage.setOpen24h(ticker.getOpen24h().stripTrailingZeros().toPlainString());
        tickerFeedMessage.setHigh24h(ticker.getHigh24h().stripTrailingZeros().toPlainString());
        tickerFeedMessage.setLow24h(ticker.getLow24h().stripTrailingZeros().toPlainString());
        tickerFeedMessage.setVolume24h(ticker.getVolume24h().stripTrailingZeros().toPlainString());
        tickerFeedMessage.setVolume30d(ticker.getVolume30d().stripTrailingZeros().toPlainString());
        return tickerFeedMessage;
    }

}
