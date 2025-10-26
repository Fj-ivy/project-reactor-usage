package com.ivy.rp.demo.api;

import reactor.core.Exceptions;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;

/**
 * @author fangjie33
 * @date 2025/10/16 13:28
 * @description
 */
public class MonoZipExamples {
    public static void main(String[] args) {
//       zip();
       zipDelayErrorExample();
    }

    public static void zip() {
        // 模拟三个独立的异步操作
        Mono<String> userMono = Mono.just("用户ID: 1001")
                .delayElement(Duration.ofMillis(200)); // 模拟耗时操作

        Mono<Integer> orderCountMono = Mono.just(5)
                .delayElement(Duration.ofMillis(300)); // 模拟耗时操作

        Mono<Double> balanceMono = Mono.just(1599.99)
                .delayElement(Duration.ofMillis(100)); // 模拟耗时操作

        Mono<String> combinedMono = Mono.zip(userMono, orderCountMono, balanceMono)
                .map(tuple -> {
                    // 通过 tuple 获取三个结果
                    String user = tuple.getT1();
                    Integer orderCount = tuple.getT2();
                    Double balance = tuple.getT3();
                    return String.format("用户信息: %s, 订单数量: %d, 账户余额: %.2f",
                            user, orderCount, balance);
                });
        // 订阅并打印结果
        combinedMono.subscribe(
                result -> System.out.println("汇总结果: " + result),
                error -> System.err.println("错误: " + error.getMessage())
        );


        // 阻塞等待（仅示例用，实际生产环境避免使用）
        try { Thread.sleep(1000); } catch (InterruptedException e) { e.printStackTrace(); }
    }

    public static void zipDelayErrorExample() {
        Mono<String> task1 = Mono.just("任务1成功")
                .delayElement(Duration.ofMillis(100));
        Mono<Object> task2 = Mono.error(new RuntimeException("任务2失败"))
                .delayElement(Duration.ofMillis(200));
        Mono<String> task3 = Mono.just("任务3成功")
                .delayElement(Duration.ofMillis(150));

//        // 普通zip
//        Mono.zip(task1, task2, task3).subscribe(
//                result -> System.out.println("结果: " + result),
//                error -> System.err.println("错误: " + error.getMessage())
//        );

        System.out.println("\n=== zipDelayError 行为 ===");
        // zipDelayError 处理
        Mono.zipDelayError(task1, task2, task3)
                .subscribe(
                        result -> System.out.println("结果: " + result),
                        error -> {
                            System.err.println("错误处理:");
                            // 通用方式获取所有异常（不依赖 CompositeException）
                            List<Throwable> exceptions = reactor.core.Exceptions.unwrapMultiple(error);
                            exceptions.forEach(e -> System.err.println(" - " + e.getMessage()));
                        }
                );


        // 阻塞等待（仅示例用）
        try { Thread.sleep(1000); } catch (InterruptedException e) { e.printStackTrace(); }
    }
}
