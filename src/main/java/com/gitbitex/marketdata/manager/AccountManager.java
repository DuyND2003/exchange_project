package com.gitbitex.marketdata.manager;

import com.gitbitex.marketdata.entity.AccountEntity;
import com.gitbitex.marketdata.repository.AccountRepository;
import com.gitbitex.marketdata.repository.BillRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.Collection;
import java.util.List;

@Slf4j
@Component
@RequiredArgsConstructor
public class AccountManager {
    private final AccountRepository accountRepository;
    private final BillRepository billRepository;

    public List<AccountEntity> getAccounts(String userId) {
        return accountRepository.findAccountsByUserId(userId);
    }

    /**
     * Lưu một tập các AccountEntity xuống DB.
     * - Thoát sớm nếu không có gì để lưu (tránh hit DB).
     * - Đo thời gian thao tác để theo dõi hiệu năng.
     * - Ghi log số bản ghi đã lưu cùng thời lượng thực thi (ms).
     *
     * @param accounts tập các tài khoản cần lưu (insert/update tuỳ repository)
     */
    public void saveAll(Collection<AccountEntity> accounts) {
        // (Bảo vệ null) Nếu không có dữ liệu hoặc danh sách rỗng thì không làm gì
        if (accounts.isEmpty()) {
            return;
        }

        long t1 = System.currentTimeMillis();
        accountRepository.saveAll(accounts);
        logger.info("saved {} account(s) ({}ms)", accounts.size(), System.currentTimeMillis() - t1);
    }
}
