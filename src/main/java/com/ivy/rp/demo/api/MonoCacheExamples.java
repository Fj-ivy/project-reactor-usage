package com.ivy.rp.demo.api;

import reactor.core.publisher.Mono;

import java.time.Duration;

/**
 * @author fangjie33
 * @date 2025/9/6 17:50
 * @description
 */
public class MonoCacheExamples {
    public static void main(String[] args) throws InterruptedException {
        Mono<String> cache = Mono.fromSupplier(() -> {
            System.out.println("开始执行耗时操作，数据库查询......");
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return "操作结果";
        }).cache(Duration.ofSeconds(2));

        cache.subscribe(System.out::println);
        cache.subscribe(System.out::println);
        Thread.sleep(2000);
        cache.subscribe(System.out::println);
    }
}
