package com.ivy.rp.demo.api;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.time.LocalTime;

/**
 * @author fangjie33
 * @date 2025/9/6 12:45
 * @description
 */
public class MonoDelayExamples {
    public static void main(String[] args) throws InterruptedException {
//        basicDelayExample();
//        delayWithActionExample();

        delayUntilBasicExample();
//        delayUntilExample();

        Thread.sleep(100000);
    }

    private static void basicDelayExample() {
        System.out.println("基本延迟示例 - 开始时间: " + System.currentTimeMillis());

        Mono.delay(Duration.ofSeconds(2))
                .subscribe(
                        // 延迟时间到后会收到0这个值
                        time -> System.out.println("基本延迟示例 - 延迟结束: " + System.currentTimeMillis() + ", 收到值: " + time),
                        error -> System.err.println("发生错误: " + error),
                        () -> System.out.println("基本延迟示例 - 完成信号")
                );
    }

    private static void delayWithActionExample() {
        System.out.println("\n延迟后执行操作 - 开始时间: " + System.currentTimeMillis());

        Mono.delay(Duration.ofSeconds(3))
                .then(Mono.fromRunnable(() -> {
                    System.out.println("延迟后执行操作 - 执行延迟任务: " + System.currentTimeMillis());
                    // 这里可以放置需要延迟执行的代码
                }))
                .subscribe(
                        null,
                        error -> System.err.println("发生错误: " + error),
                        () -> System.out.println("延迟后执行操作 - 任务完成")
                );
    }

    private static void delayUntilBasicExample() {
        Flux.range(1, 10)
                .delayUntil(num -> {
                    return Mono.delay(Duration.ofSeconds(num));
                })
                .subscribe(num -> System.out.println("接收元素: " + num + ", 时间: " + LocalTime.now()),
                        error -> System.err.println("发生错误" + error.getMessage()),
                        () -> System.out.println("完成信号"));
    }

    private static void delayUntilExample() {
        Flux.range(1, 5)
                .delayUntil(num -> {
                    if (num % 2 == 0) {
                        return Mono.delay(Duration.ofSeconds(2));
                    } else {
                        // 奇数不延迟，直接发送
                        return Mono.empty();
                    }
                })
                .subscribe(
                        num -> System.out.println("接收元素: " + num + ", 时间: " + LocalTime.now()),
                        error -> System.err.println("发生错误: " + error),
                        () -> System.out.println("完成信号")
                );

    }
}
