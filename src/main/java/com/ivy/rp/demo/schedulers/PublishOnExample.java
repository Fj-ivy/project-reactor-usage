package com.ivy.rp.demo.schedulers;

import reactor.core.publisher.Flux;
import reactor.core.scheduler.Schedulers;

public class PublishOnExample {
    public static void main(String[] args) {
        Flux.range(1, 3)
                .map(i -> {
                    System.out.println("map 1:" + i + "- <线程>：" + Thread.currentThread().getName());
                    return i * 2;
                })
                // 切换下游操作到IO线程池
                .publishOn(Schedulers.boundedElastic())
                .map(i -> {
                    System.out.println("map 2:" + i + "- <线程>：" + Thread.currentThread().getName());
                    return i + 1;
                })
                .doOnNext(i -> {
                    System.out.println("订阅者接受:" + i + "- <线程>" + Thread.currentThread().getName());
                }).blockLast();
    }
}
