package com.ivy.rp.demo.cancel;

import reactor.core.Disposable;
import reactor.core.publisher.Flux;

import java.time.Duration;

public class DisposableCancelExample {
    public static void main(String[] args) throws InterruptedException {
        // 创建一个持续发射数据的流
        Flux<Long> dataStream = Flux.interval(Duration.ofMillis(300))
                .doOnCancel(() -> {
                    System.out.println("===== 检测到流被取消 =====");
                    // 创建异常并打印堆栈，用于追踪取消源头
                    new Exception("取消操作追踪点").printStackTrace();
                    System.out.println("=========================");
                })
                .doOnNext(value -> System.out.println("发射数据: " + value));

        // 模拟可能的取消场景
        Disposable disposable = dataStream.subscribe(
                value -> {
                    // 场景1: 业务逻辑主动取消
                    if (value >= 2) {
                        System.out.println("业务逻辑决定取消订阅");
//                        disposable.dispose();
                    }
                },
                error -> System.err.println("错误: " + error),
                () -> System.out.println("流正常完成")
        );

        disposable.dispose();

        Thread.sleep(2000);
    }

    public static void autoDispose(Disposable disposable) {

    }
}
