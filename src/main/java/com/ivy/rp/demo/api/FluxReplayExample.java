package com.ivy.rp.demo.api;

import reactor.core.publisher.ConnectableFlux;
import reactor.core.publisher.Flux;

import java.time.Duration;

/**
 * @author fangjie33
 * @date 2025/11/18 18:25
 * @description
 */
public class FluxReplayExample {
    public static void main(String[] args) throws InterruptedException {

        history();
    }

    // 缓存所有历史数据
    public static void history() throws InterruptedException {
        ConnectableFlux<Integer> replayFlux =Flux.range(1,3)
                // 模拟异步发射元素
                .delayElements(Duration.ofMillis(100))
                .replay(); // 开启重放功能

        replayFlux.subscribe(
                System.out::println,
                error -> System.out.println(error.getMessage()),
                () -> System.out.println("订阅者1 完成")
        );

        Thread.sleep(5000);

        replayFlux.subscribe(
                System.out::println,
                error -> System.out.println(error.getMessage()),
                ()-> System.out.println("订阅者2 完成")
        );

        replayFlux.connect();
        Thread.sleep(1000);
    }
}
