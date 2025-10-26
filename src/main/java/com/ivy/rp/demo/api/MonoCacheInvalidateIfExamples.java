package com.ivy.rp.demo.api;

import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * @author fangjie33
 * @date 2025/9/6 17:50
 * @description
 */
public class MonoCacheInvalidateIfExamples {
    public static void main(String[] args) throws InterruptedException {
        // 用于控制失效条件的开关
        AtomicBoolean shouldInvalidate = new AtomicBoolean(false);

        // 创建基础Mono并添加缓存
        Mono<String> cachedMono = Mono.fromSupplier(() -> {
            System.out.println("执行实际计算");
            return "计算结果_" + System.currentTimeMillis();
        })
                .cache(Duration.ofMinutes(5))
                .cacheInvalidateIf((param) -> {
                    boolean b = shouldInvalidate.get();
                    System.out.println("cacheInvalidateIf: " + b);
                    return b;
                });

        System.out.println("=== 第一次订阅 ===");
        cachedMono.subscribe(result -> System.out.println("结果: " + result));
        Thread.sleep(500);

        System.out.println("\n=== 第二次订阅 (使用缓存) ===");
        cachedMono.subscribe(result -> System.out.println("结果: " + result));
        Thread.sleep(500);

        // 开启失效开关（修改同一个条件）
        shouldInvalidate.set(true);
        System.out.println("\n=== 第三次订阅 (失效条件开启) ===");
        cachedMono.subscribe(result -> System.out.println("结果: " + result));
        Thread.sleep(500);

        // 关闭失效开关
        shouldInvalidate.set(false);
        System.out.println("\n=== 第四次订阅 (使用新缓存) ===");
        cachedMono.subscribe(result -> System.out.println("结果: " + result));
        Thread.sleep(500);
    }
}
