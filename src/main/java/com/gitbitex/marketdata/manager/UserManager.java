package com.gitbitex.marketdata.manager;

import com.gitbitex.marketdata.entity.User;
import com.gitbitex.marketdata.repository.UserRepository;
import lombok.RequiredArgsConstructor;
import org.redisson.api.RedissonClient;
import org.springframework.stereotype.Component;
import org.springframework.util.DigestUtils;

import java.nio.charset.StandardCharsets;
import java.util.Date;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
/**
 * UserManager
 *
 * Layer: Domain Service / User Management
 *
 * Nhiệm vụ chính:
 * - Quản lý người dùng (User).
 * - Tạo tài khoản, xác thực đăng nhập, quản lý access token (Redis).
 *
 * Các hành vi chính:
 * - createUser(email, password):
 *      + Kiểm tra email đã tồn tại chưa trong DB.
 *      + Nếu chưa, tạo User mới với UUID, sinh salt riêng và hash password.
 *      + Lưu User vào DB qua UserRepository.
 *
 * - generateAccessToken(user, sessionId):
 *      + Sinh accessToken dạng "userId:sessionId:secret".
 *      + Secret được tạo từ userId + email + passwordHash.
 *      + Lưu token vào Redis với TTL = 14 ngày.
 *
 * - deleteAccessToken(accessToken):
 *      + Xoá accessToken trong Redis → user sẽ bị đăng xuất.
 *
 * - getUserByAccessToken(accessToken):
 *      + Kiểm tra token có tồn tại trong Redis không.
 *      + Tách accessToken thành 3 phần (userId, sessionId, secret).
 *      + Tìm User từ DB theo userId.
 *      + So sánh secret với secret sinh lại từ User.
 *      + Nếu khớp → trả về User, ngược lại → null.
 *
 * - getUser(email, password):
 *      + Tìm User theo email.
 *      + Hash password nhập vào với salt, so sánh với passwordHash trong DB.
 *      + Nếu khớp → trả về User, ngược lại → null.
 *
 * Private helper:
 * - encryptPassword: Hash password + salt bằng MD5.
 * - generateAccessTokenSecret: Sinh secret cho token từ userId + email + passwordHash.
 * - redisKeyForAccessToken: Sinh key Redis với prefix "token.".
 *
 * Ý nghĩa:
 * - Đảm bảo hệ thống có thể quản lý đăng ký, đăng nhập và xác thực người dùng.
 * - Dùng Redis để lưu accessToken cho hiệu năng cao và dễ kiểm soát thời gian sống của phiên đăng nhập.
 */

@Component
@RequiredArgsConstructor
public class UserManager {
    private final UserRepository userRepository;
    private final RedissonClient redissonClient;
    private final AccountManager accountManager;

    public User createUser(String email, String password) {
        // kiểm tra email đã tồn tại chưa
        User user = userRepository.findByEmail(email);
        if (user != null) {
            throw new RuntimeException("duplicate email address");
        }

        // tạo user mới, sinh UUID và hash password với salt riêng
        user = new User();
        user.setId(UUID.randomUUID().toString());
        user.setEmail(email);
        user.setPasswordSalt(UUID.randomUUID().toString());
        user.setPasswordHash(encryptPassword(password, user.getPasswordSalt()));
        userRepository.save(user);
        return user;
    }

    public String generateAccessToken(User user, String sessionId) {
        // accessToken = userId : sessionId : secret
        String accessToken = user.getId() + ":" + sessionId + ":" + generateAccessTokenSecret(user);

        // lưu token vào Redis với TTL = 14 ngày (value chỉ là ngày hiện tại)
        redissonClient.getBucket(redisKeyForAccessToken(accessToken))
                .set(new Date().toString(), 14, TimeUnit.DAYS);

        return accessToken;
    }

    public void deleteAccessToken(String accessToken) {
        // xóa accessToken trong Redis
        redissonClient.getBucket(redisKeyForAccessToken(accessToken)).delete();
    }

    public User getUserByAccessToken(String accessToken) {
        if (accessToken == null) {
            return null;
        }

        // check token còn tồn tại trong Redis không
        Object val = redissonClient.getBucket(redisKeyForAccessToken(accessToken)).get();
        if (val == null) {
            return null;
        }

        // accessToken phải có đúng 3 phần
        String[] parts = accessToken.split(":");
        if (parts.length != 3) {
            return null;
        }

        String userId = parts[0];
        User user = userRepository.findByUserId(userId);
        if (user == null) {
            return null;
        }

        // xác minh secret trong token có khớp với user không
        if (!parts[2].equals(generateAccessTokenSecret(user))) {
            return null;
        }
        return user;
    }

    public User getUser(String email, String password) {
        User user = userRepository.findByEmail(email);
        if (user == null) {
            return null;
        }

        // so sánh password đã hash với hash lưu trong DB
        if (user.getPasswordHash().equals(encryptPassword(password, user.getPasswordSalt()))) {
            return user;
        }
        return null;
    }

    // Hash password + salt bằng MD5
    private String encryptPassword(String password, String saltKey) {
        return DigestUtils.md5DigestAsHex((password + saltKey).getBytes(StandardCharsets.UTF_8));
    }

    // Sinh secret cho token dựa vào userId + email + passwordHash
    private String generateAccessTokenSecret(User user) {
        String key = user.getId() + user.getEmail() + user.getPasswordHash();
        return DigestUtils.md5DigestAsHex(key.getBytes(StandardCharsets.UTF_8));
    }

    // Tạo key Redis (prefix "token.")
    private String redisKeyForAccessToken(String accessToken) {
        return "token." + accessToken;
    }
}

