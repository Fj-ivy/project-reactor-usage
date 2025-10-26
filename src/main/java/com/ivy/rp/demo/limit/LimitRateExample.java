package com.ivy.rp.demo.limit;

import reactor.core.publisher.Flux;
import reactor.core.scheduler.Schedulers;

public class LimitRateExample {
    public static void main(String[] args) {
        Flux<Integer> flux = Flux.range(1, 100)
                .doOnRequest(n -> System.out.println("上游收到的请求： " + n))
                .doOnNext(i -> System.out.println("发送元素: " + i));

        flux.limitRate(10)
                .publishOn(Schedulers.boundedElastic())
                .doOnNext(i -> {
                    try {
                        Thread.sleep(1000);
                    } catch (InterruptedException e) {
                        //
                        Thread.currentThread().interrupt();
                    }
                    System.out.println("处理元素: " + i);
                }).blockLast(); // 等待流处理完成
    }
}
