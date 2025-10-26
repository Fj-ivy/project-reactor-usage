package com.ivy.rp.demo.api;

import reactor.core.publisher.Mono;
import reactor.util.context.Context;

import java.time.LocalTime;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * @author fangjie33
 * @date 2025/8/29 01:13
 * @description
 */
public class MonoDeferExamples {
    // 1、基本用法, 并对比just 方法
    public static void basicExample() {
        // 1、直接创建，并且仅执行一次
        Mono<LocalTime> just = Mono.just(LocalTime.now());

        just.subscribe(time -> System.out.println("第一次订阅: " + time));
        try {
            TimeUnit.SECONDS.sleep(2);
        } catch (InterruptedException e) {
            e.printStackTrace();
        }
        just.subscribe(time -> System.out.println("第二次订阅: " + time));

        System.out.println("\n=== 使用defer的Mono ===");
        // 2、defer 方法， 每次订阅都会执行
        Mono<LocalTime> defer = Mono.defer(() -> Mono.just(LocalTime.now()));
        defer.subscribe(time -> System.out.println("第一次订阅: " + time));
        try {
            TimeUnit.SECONDS.sleep(2);
        } catch (InterruptedException e) {
            e.printStackTrace();
        }
        defer.subscribe(time -> System.out.println("第二次订阅: " + time));
    }

    public static void stateDependentExample() {
        AtomicInteger counter = new AtomicInteger(0);
        Mono<Integer> defer = Mono.defer(() -> Mono.just(counter.getAndIncrement()));

        System.out.println("\n=== 依赖外部状态的示例 ===");
        defer.subscribe(value -> System.out.println("订阅结果: " + value)); // 1
        defer.subscribe(value -> System.out.println("订阅结果: " + value)); // 2
        defer.subscribe(value -> System.out.println("订阅结果: " + value)); // 3
    }

    public static void dynamicExample(boolean useCache) {
        Mono.defer(() -> {
            if (useCache) {
                return Mono.just("从缓存获取数据");
            } else {
                return Mono.just("从数据库获取数据");
            }
        }).subscribe(data -> System.out.println("Received data: " + data));
    }

    public static void fromCallableExample(boolean useCache) {
        Mono.fromCallable(() -> {
            if (useCache) {
                return "从缓存获取数据";
            } else {
                return "从数据库获取数据";
            }
        }).subscribe(data -> System.out.println("Received data: " + data));
    }

    public static void deferContextualExample() {
        Mono<String> transformed = Mono.just("完成操作")
                .transformDeferredContextual((mono, context) -> {
                    String userId = context.get("userId");
                    String userRole = context.getOrDefault("userRole", "USER");
                    return mono.map(result -> String.format("[%s(%s)]: %s", userId, userRole, result));
                });

        Mono<String> contextual = Mono.deferContextual(context -> {
            String operationName = context.get("operationName");
            // 根据上下文动态创建Mono
            return Mono.just("执行 " + operationName + " 成功");
        });

        Mono.zip(transformed, contextual)
                .map(tuple -> tuple.getT1() + " ; " + tuple.getT2())
                .contextWrite(Context.of("userId", "user123", "operationName", "数据同步"))
                .contextWrite(Context.of("userRole", "ADMIN"))
                .subscribe(System.out::println);
    }

    public static void main(String[] args) {
//        basicExample();
//        stateDependentExample();
//
//        dynamicExample(true);
//        dynamicExample(false);
//
//        System.out.println(">>> 使用 fromCallable 方法");
//        fromCallableExample(true); // Received data: MonoJust
//        fromCallableExample(false); // Received data: MonoJust

        deferContextualExample();
    }
}
