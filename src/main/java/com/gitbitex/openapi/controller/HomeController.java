package com.gitbitex.openapi.controller;

import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.GetMapping;
/**
 * HomeController
 *
 * Controller phục vụ mục đích routing cho frontend (SPA).
 *
 * Endpoint:
 * - GET /trade/* hoặc /account/* → forward về /index.html.
 *
 * Ý nghĩa:
 * - Dùng khi frontend là Single Page Application (React, Vue, Angular...).
 * - Cho phép client refresh trực tiếp các route (vd: /trade/BTC-USD) mà không bị 404,
 *   vì backend sẽ luôn forward về index.html để frontend handle routing.
 */
@Controller
public class HomeController {
    @GetMapping(value = {"trade/*", "account/*"})
    public String test() {
        return "forward:/index.html";
    }
}


