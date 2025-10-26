package com.ivy.rp.demo.limit;

import reactor.core.publisher.Flux;

import java.util.function.Function;

public class TransformExample {
    public static void main(String[] args) {
        // 在transform中封装filter：只保留偶数
        Function<Flux<Integer>, Flux<Integer>> filterProcessor = flux -> flux
                .doOnNext(num -> System.out.println("处理元素: " + num))
                .filter(num -> num % 2 == 0); // 过滤奇数，保留偶数

        // 源数据流：1-6（包含奇数和偶数）
        Flux<Integer> numberFlux = Flux.just(1, 2, 3, 4, 5, 6)
                .transform(filterProcessor)
                .doOnComplete(() -> System.out.println("流处理完成（所有元素均已处理）"));

        numberFlux.subscribe(
                evenNum -> System.out.println("订阅者收到: " + evenNum),
                error -> System.err.println("错误: " + error),
                () -> System.out.println("订阅者感知到流结束")
        );
    }
}
