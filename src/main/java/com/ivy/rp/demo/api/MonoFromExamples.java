package com.ivy.rp.demo.api;

import reactor.core.publisher.Mono;

import java.util.concurrent.*;

/**
 * @author fangjie33
 * @date 2025/8/29 01:57
 * @description
 */
public class MonoFromExamples {
    // 模拟有返回值的同步操作
    public static void fromCallableExample() {
        Callable<String> dbQuery = () -> {
            // 模拟数据库查询（同步阻塞操作）
            Thread.sleep(1000);
            return "姓名：张三，年龄：25, 描述：fromCallable";
        };

        Mono<String> result = Mono.fromCallable(dbQuery)
                .doOnError(e -> System.err.println("查询失败: " + e.getMessage()));

        result.subscribe(data -> System.out.println("收到数据: " + data));
    }

    // 模拟异步有返回值的
    public static void fromCompletableStageExample() {
        Mono<String> result = Mono.fromCompletionStage(CompletableFuture.supplyAsync(() -> {
            // 模拟数据库查询（异步操作）
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                e.printStackTrace();
            }
            return "姓名：张三，年龄：25, 描述：fromCompletionStage";
        }));

        result.subscribe(data -> System.out.println("收到数据: " + data));
    }

    public static void fromFutureExample() {
        Mono<String> result = Mono.fromFuture(CompletableFuture.supplyAsync(() -> {
            // 模拟数据库查询（异步操作）
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                e.printStackTrace();
            }
            return "姓名：张三，年龄：25, 描述：fromFuture";
        }));

        result.subscribe(data -> System.out.println("收到数据: " + data));
    }


    public static void main(String[] args) throws InterruptedException {
//        fromCallableExample();
//        fromCompletableStageExample();
//
        fromFutureExample();

        Thread.sleep(1000);
    }
}
