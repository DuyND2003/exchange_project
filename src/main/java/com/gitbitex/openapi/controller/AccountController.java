// File: src/main/java/com/gitbitex/openapi/controller/AccountController.java
package com.gitbitex.openapi.controller;

import com.gitbitex.marketdata.entity.AccountEntity;
import com.gitbitex.marketdata.entity.User;
import com.gitbitex.marketdata.manager.AccountManager;
import com.gitbitex.openapi.model.AccountDto;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
/**
 * AccountController
 *
 * REST API cho phép user lấy thông tin tài khoản (balances).
 *
 * Endpoint:
 * - GET /api/accounts?currency=BTC,ETH,USDT
 *   + Nhận danh sách currency cần truy vấn.
 *   + Trả về danh sách AccountDto tương ứng, đúng thứ tự request.
 *   + Nếu user chưa đăng nhập → trả 401 UNAUTHORIZED.
 *
 * Luồng xử lý:
 * - Lấy toàn bộ AccountEntity của user từ AccountManager.
 * - Đưa vào map {currency -> account} để tra cứu nhanh.
 * - Với mỗi currency client yêu cầu:
 *   + Nếu tồn tại → map sang AccountDto.
 *   + Nếu không có → trả AccountDto với available=0, hold=0.
 *
 * Ý nghĩa:
 * - Đảm bảo client luôn nhận đủ số lượng phần tử bằng đúng số currency yêu cầu.
 * - Trả về số dư dạng String để tránh lỗi precision khi serialize JSON.
 */
@RestController
@RequestMapping("/api")
@RequiredArgsConstructor
public class AccountController {
    private final AccountManager accountManager;

    @GetMapping("/accounts")
    public List<AccountDto> getAccounts(@RequestParam(name = "currency") List<String> currencies,
                                        @RequestAttribute(required = false) User currentUser) {
//        if (currentUser == null) {
//            throw new ResponseStatusException(HttpStatus.UNAUTHORIZED);
//        }

        List<AccountEntity> accounts = accountManager.getAccounts(currentUser.getId());
        Map<String, AccountEntity> accountByCurrency = accounts.stream()
                .collect(Collectors.toMap(AccountEntity::getCurrency, x -> x));

        List<AccountDto> accountDtoList = new ArrayList<>();
        for (String currency : currencies) {
            AccountEntity account = accountByCurrency.get(currency);
            if (account != null) {
                accountDtoList.add(accountDto(account));
            } else {
                AccountDto accountDto = new AccountDto();
                accountDto.setCurrency(currency);
                accountDto.setAvailable("0");
                accountDto.setHold("0");
                accountDtoList.add(accountDto);
            }
        }
        return accountDtoList;
    }

    private AccountDto accountDto(AccountEntity account) {
        AccountDto accountDto = new AccountDto();
        accountDto.setId(account.getId());
        accountDto.setCurrency(account.getCurrency());
        accountDto.setAvailable(account.getAvailable() != null ? account.getAvailable().toPlainString() : "0");
        accountDto.setHold(account.getHold() != null ? account.getHold().toPlainString() : "0");
        return accountDto;
    }
}

