package com.gitbitex.matchingengine.snapshot;

import com.alibaba.fastjson.JSON;
import com.gitbitex.enums.OrderStatus;
import com.gitbitex.matchingengine.Account;
import com.gitbitex.matchingengine.Order;
import com.gitbitex.matchingengine.Product;
import com.mongodb.ClientSessionOptions;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.*;
import lombok.extern.slf4j.Slf4j;
import org.bson.conversions.Bson;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.function.Consumer;

/**
 * EngineSnapshotManager
 *
 * Layer: Infrastructure (Engine State Snapshot & Recovery)
 *
 * Nhiệm vụ chính:
 * - Quản lý snapshot trạng thái toàn bộ Matching Engine (state, accounts, orders, products).
 * - Cho phép khôi phục (restore) dữ liệu khi consumer rebalance hoặc hệ thống restart.
 * - Lưu snapshot xuống MongoDB theo cơ chế transaction (đảm bảo tính nhất quán).
 *
 * Hành vi:
 * - runInSession(consumer):
 *      + Tạo một MongoDB session (snapshot transaction) và chạy consumer với session đó.
 * - getProducts(session): Truy xuất danh sách products từ snapshot.
 * - getAccounts(session): Truy xuất danh sách accounts từ snapshot.
 * - getOrders(session, productId): Truy xuất danh sách orders của 1 product, sort theo sequence.
 * - getEngineState(session): Lấy EngineState từ snapshot_engine (id="default").
 *
 * - save(engineState, accounts, orders, products):
 *      + Ghi đồng thời engineState, accounts, orders, products vào snapshot collections.
 *      + Sử dụng transaction → commit nếu thành công, rollback nếu lỗi.
 *      + Orders:
 *          * Nếu status=OPEN → upsert.
 *          * Nếu status≠OPEN → delete.
 *
 * Thành phần sử dụng:
 * - OrderBookSnapshotThread: khi consumer rebalance, gọi stateStore để khôi phục offset + order book.
 * - Persistence Layer: lưu định kỳ snapshot để hỗ trợ khởi động lại an toàn.
 *
 * => Đây là “bộ nhớ dài hạn” của Matching Engine,
 *    đảm bảo khi service restart hoặc consumer mất partition, hệ thống vẫn có thể
 *    khôi phục trạng thái OrderBook/Account/Product chính xác, không mất dữ liệu.
 */

@Slf4j
@Component
public class EngineSnapshotManager {
    private final MongoCollection<EngineState> engineStateCollection;
    private final MongoCollection<Account> accountCollection;
    private final MongoCollection<Order> orderCollection;
    private final MongoCollection<Product> productCollection;
    private final MongoClient mongoClient;

    public EngineSnapshotManager(MongoClient mongoClient, MongoDatabase database) {
        this.mongoClient = mongoClient;
        this.engineStateCollection = database.getCollection("snapshot_engine", EngineState.class);
        this.accountCollection = database.getCollection("snapshot_account", Account.class);
        this.orderCollection = database.getCollection("snapshot_order", Order.class);
        this.orderCollection.createIndex(Indexes.descending("product_id", "sequence"), new IndexOptions().unique(true));
        this.productCollection = database.getCollection("snapshot_product", Product.class);
    }

    public void runInSession(   Consumer<ClientSession> consumer) {
        try (ClientSession session = mongoClient.startSession(ClientSessionOptions.builder().snapshot(true).build())) {
            consumer.accept(session);
        }
    }

    public List<Product> getProducts(ClientSession session) {
        return this.productCollection
                .find(session)
                .into(new ArrayList<>());
    }

    public List<Account> getAccounts(ClientSession session) {
        return this.accountCollection
                .find(session)
                .into(new ArrayList<>());
    }

    public List<Order> getOrders(ClientSession session, String productId) {
        return this.orderCollection
                .find(session, Filters.eq("productId", productId))
                .sort(Sorts.ascending("sequence"))
                .into(new ArrayList<>());
    }

    public EngineState getEngineState(ClientSession session) {
        return engineStateCollection
                .find(session, Filters.eq("_id", "default"))
                .first();
    }

    public void save(EngineState engineState,
                     Collection<Account> accounts,
                     Collection<Order> orders,
                     Collection<Product> products) {
        logger.info("saving snapshot: state={}, {} account(s), {} order(s), {} products",
                JSON.toJSONString(engineState), accounts.size(), orders.size(), products.size());

        List<WriteModel<Account>> accountWriteModels = buildAccountWriteModels(accounts);
        List<WriteModel<Product>> productWriteModels = buildProductWriteModels(products);
        List<WriteModel<Order>> orderWriteModels = buildOrderWriteModels(orders);
        try (ClientSession session = mongoClient.startSession()) {
            session.startTransaction();
            try {
                engineStateCollection.replaceOne(session, Filters.eq("_id", engineState.getId()), engineState,
                        new ReplaceOptions().upsert(true));

                if (!accountWriteModels.isEmpty()) {
                    accountCollection.bulkWrite(session, accountWriteModels, new BulkWriteOptions().ordered(false));
                }

                if (!productWriteModels.isEmpty()) {
                    productCollection.bulkWrite(session, productWriteModels, new BulkWriteOptions().ordered(false));
                }

                if (!orderWriteModels.isEmpty()) {
                    orderCollection.bulkWrite(session, orderWriteModels, new BulkWriteOptions().ordered(false));
                }

                session.commitTransaction();
            } catch (Exception e) {
                session.abortTransaction();
                throw new RuntimeException(e);
            }
        }
    }

    private List<WriteModel<Product>> buildProductWriteModels(Collection<Product> products) {
        List<WriteModel<Product>> writeModels = new ArrayList<>();
        if (products.isEmpty()) {
            return writeModels;
        }
        for (Product item : products) {
            Bson filter = Filters.eq("_id", item.getId());
            WriteModel<Product> writeModel = new ReplaceOneModel<>(filter, item, new ReplaceOptions().upsert(true));
            writeModels.add(writeModel);
        }
        return writeModels;
    }

    private List<WriteModel<Order>> buildOrderWriteModels(Collection<Order> orders) {
        List<WriteModel<Order>> writeModels = new ArrayList<>();
        if (orders.isEmpty()) {
            return writeModels;
        }
        for (Order item : orders) {
            Bson filter = Filters.eq("_id", item.getId());
            WriteModel<Order> writeModel;
            if (item.getStatus() == OrderStatus.OPEN) {
                writeModel = new ReplaceOneModel<>(filter, item, new ReplaceOptions().upsert(true));
            } else {
                writeModel = new DeleteOneModel<>(filter);
            }
            writeModels.add(writeModel);
        }
        return writeModels;
    }

    private List<WriteModel<Account>> buildAccountWriteModels(Collection<Account> accounts) {
        List<WriteModel<Account>> writeModels = new ArrayList<>();
        if (accounts.isEmpty()) {
            return writeModels;
        }
        for (Account item : accounts) {
            Bson filter = Filters.eq("_id", item.getId());
            WriteModel<Account> writeModel = new ReplaceOneModel<>(filter, item, new ReplaceOptions().upsert(true));
            writeModels.add(writeModel);
        }
        return writeModels;
    }

}
