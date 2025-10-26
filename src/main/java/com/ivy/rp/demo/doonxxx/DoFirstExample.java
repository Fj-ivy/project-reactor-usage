package com.ivy.rp.demo.doonxxx;

import reactor.core.publisher.Flux;
import reactor.core.scheduler.Schedulers;

import java.time.LocalDateTime;

/**
 * @author fangjie33
 * @date 2025/10/13 14:20
 * @description
 */
public class DoFirstExample {
    // doFirst 时一个副作用操作流，用于在流被订阅时，第一个元素发射之前执行的逻辑。
    // 订阅发射时，立刻执行，并且先于流的任何其它操作，（包括 onSubscribe信号后，onNext之前）
    // 当订阅者调用subscribe时立刻执行
    // subscribe() 调用 → doFirst() → onSubscribe 信号 → 流开始发射元素 → doOnNext() 等
    public static void main(String[] args) {
        System.out.println("=== 示例1：基本执行时机====");
        Flux.range(1, 2)
                .doFirst(() -> System.out.println("doFirst 流即将开始" + LocalDateTime.now()))
                .doOnSubscribe(s -> System.out.println("收到订阅者信号"))
                .doOnNext(i -> System.out.println("doOnNext 收到信号：" + i))
                .subscribe();
        System.out.println("=== 示例2:多线程执行时机 ====");
        // doFirst 在 subscribe 线程中执行
        Flux.range(1, 2)
                .publishOn(Schedulers.boundedElastic())
                .doFirst(() -> System.out.println("doFirst: 在订阅线程：" + Thread.currentThread().getName() + " 执行"))
                .doOnNext(i -> System.out.println("doOnNext: 在流线程" + Thread.currentThread().getName() + "处理数据：" + i))
                .subscribe();
    }
}
