package com.ivy.rp.demo.cache;

import reactor.core.publisher.Flux;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

public class FluxCacheExample {
    // 缓存容器：key为参数，value为缓存的Mono结果

    public static void main(String[] args) throws InterruptedException {
//       cacheExample();
//        cacheWithCapacityExample();
        cacheWithTtlExample();

    }


    public static void cacheExample() {
        // 创建一个Flux，模拟耗时操作
        Flux<Integer> dataSource = Flux.range(1, 5)
                .doOnSubscribe(s -> System.out.println("数据源被订阅"))
                .doOnNext(i -> System.out.println("生成数据: " + i));

        // 应用缓存
        Flux<Integer> cachedFlux = dataSource.cache();

        System.out.println("第一个订阅者:");
        cachedFlux.subscribe(i -> System.out.println("第一个订阅者收到: " + i));

        System.out.println("\n第二个订阅者:");
        cachedFlux.subscribe(i -> System.out.println("第二个订阅者收到: " + i));
    }

    public static void cacheWithCapacityExample() {
        // 创建一个Flux，模拟耗时操作
        Flux<Integer> dataSource = Flux.range(1, 10)
                .doOnSubscribe(s -> System.out.println("数据源被订阅"))
                .doOnNext(i -> System.out.println("生成数据: " + i));

        // 应用缓存
        Flux<Integer> cachedFlux = dataSource.cache(6);

        System.out.println("第一个订阅者:");
        cachedFlux.subscribe(i -> System.out.println("第一个订阅者收到: " + i));

        System.out.println("\n第二个订阅者:");
        cachedFlux.subscribe(i -> System.out.println("第二个订阅者收到: " + i));
    }

    public static void cacheWithTtlExample() throws InterruptedException {
        // 创建一个Flux，模拟耗时操作
        Flux<Integer> dataSource = Flux.range(1, 5)
                .doOnSubscribe(s -> System.out.println("数据源被订阅"))
                .doOnNext(i -> System.out.println("生成数据: " + i));

        // 应用缓存
        Flux<Integer> cachedFlux = dataSource.cache(Duration.ofSeconds(1));

        System.out.println("第一个订阅者:");
        cachedFlux.subscribe(i -> System.out.println("第一个订阅者收到: " + i));

        System.out.println("\n第二个订阅者:");
        cachedFlux.subscribe(i -> System.out.println("第二个订阅者收到: " + i));

        TimeUnit.SECONDS.sleep(3);

        // 缓存失效重新执行
        System.out.println("\n第三个订阅者:");
        cachedFlux.subscribe(i -> System.out.println("第三个订阅者收到: " + i));
    }
}
