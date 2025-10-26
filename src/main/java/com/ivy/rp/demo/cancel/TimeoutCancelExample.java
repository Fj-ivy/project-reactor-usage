package com.ivy.rp.demo.cancel;

import reactor.core.publisher.Flux;
import reactor.core.publisher.SignalType;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

/**
 * @author fangjie33
 * @date 2025/8/23 13:18
 * @description
 */
public class TimeoutCancelExample {
    public static void main(String[] args) throws InterruptedException {
        Flux.interval(Duration.ofSeconds(2)) // 上游：每2秒产生1个元素
                // 1. 专门监听“取消”事件
                .doOnCancel(() -> System.out.println("✅ 上游流被取消（timeout触发）"))
                // 2. 监听所有终止信号（可选，可区分取消/完成/错误）
                .doFinally(signal -> {
                    if (signal == SignalType.CANCEL) {
                        System.out.println("✅ 从doFinally捕获：上游流被取消");
                    }
                })
                .timeout(Duration.ofSeconds(1)) // 超时1秒（必然触发）
                .subscribe(
                        data -> System.out.println("下游接收：" + data),
                        error -> System.out.println("❌ 发生错误：" + error.getMessage())
                );

        // 防止主线程退出（Flux.interval运行在守护线程）
        TimeUnit.SECONDS.sleep(10);
    }
}
