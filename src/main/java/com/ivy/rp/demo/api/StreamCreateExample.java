package com.ivy.rp.demo.api;

import reactor.core.publisher.Flux;
import reactor.util.function.Tuples;

import java.time.Duration;
import java.util.logging.Logger;

public class StreamCreateExample {
    public static void main(String[] args) throws InterruptedException {
        Logger log = Logger.getLogger(StreamCreateExample.class.getName());



//        Flux<Integer> ints = Flux.range(1, 4)
//                .map(i -> {
//                    if (i <= 3) return i;
//                    throw new RuntimeException("Got to 4");
//                });
//
//        ints.subscribe(System.out::println, System.out::println);
//
//        Flux.range(1, 4)
//                        .subscribe(System.out::println,
//                        err-> System.err.println(err),
//                         ()-> System.out.println("Done"));

//        Flux.push(emitter ->
//                        // 瞬间将 1000 个元素全部发射到流中，存在性能和背压问题
//                        IntStream.range(2000,3000).forEach(emitter::next),
//                        // 策略
//                        FluxSink.OverflowStrategy.LATEST
//                )
//                .delayElements(Duration.ofSeconds(1))
//                .doOnNext(e -> log.info("onNext: " + e))
//                .blockLast();

        // push/create 以编程的方式创建流， 当我们想使用更加复杂的方式来在流程生成信号，
        // 或者将对象的生命周期绑定到响应式流的生命周期
        // push：单线程发送

//        Flux<Integer> pushFlux = Flux.push(sink -> {
//            new Thread(() -> {
//                try {
//                    for (int i = 0; i < 10; i++) {
//                        // 检查下游是否已经取消
//                        if (sink.isCancelled()) {
//                            log.info("取消订阅");
//                            break;
//                        }
//                        long l = sink.requestedFromDownstream();
//                        log.info("下游能接受的数量:"+l);
//                        // 发射元素
//                        sink.next(i);
//                        Thread.sleep(100); // 模拟耗时
//                    }
//                    // 数据发送完毕
//                    sink.complete();
//                }catch (InterruptedException e){
//                    sink.error(e);
//                }
//            }).start();
//        });
//
//        pushFlux
//                // 模拟背压，1s处理一个
//                .delayElements(Duration.ofSeconds(1))
//                .subscribe(i -> log.info("onNext: " + i),
//                        error -> log.info("错误: " + error.getMessage()),
//                        () -> log.info("流完成"));


//        Flux<Integer> createFlux = Flux.create(sink -> {
//            // 启动三个线程并发，发送元素到流中
//            for (int threadId = 1; threadId <= 3; threadId++) {
//                int finalThreadId = threadId;
//                new Thread(() -> {
//                    try{
//                        for (int i = 1; i<= 10; i++) {
//                            if (sink.isCancelled()) {
//                                break;
//                            }
//                           int value= finalThreadId* 10 + i;
//                            sink.next(value);
//                            log.info("线程" + finalThreadId + "发射: " + value);
//
//                            Thread.sleep(1000);
//                        }
//                    }catch (InterruptedException e) {
//                        sink.error(e);
//                    }
//                }).start();
//            }
//        }, FluxSink.OverflowStrategy.BUFFER);
//
//
//        // 订阅并处理元素（模拟下游处理较慢）
//        createFlux
//                .publishOn(Schedulers.boundedElastic())
//                .subscribe(
//                        i -> {
//                            try {
//                                Thread.sleep(200); // 模拟下游处理耗时
//                            } catch (InterruptedException e) {
//                                throw new RuntimeException(e);
//                            }
//                            System.out.println("接收: " + i);
//                        },
//                        error -> System.err.println("错误: " + error.getMessage()),
//                        () -> System.out.println("流完成")
//                );

        // generate 方法，基于生成器的内部处理状态创建复杂的序列
        // 1. 需要初始状态和一个函数，函数根据状态计算下一个状态
        Flux.generate(()-> Tuples.of(0L,1L),
                (state, sink) -> {
            log.info("generated value: " + state);
            sink.next(state.getT2());

            long newValue = state.getT1() + state.getT2();
            return Tuples.of(state.getT2(), newValue);
        })
                .delayElements(Duration.ofMillis(1))
                .take(7) // 仅取前7个
                .subscribe(e -> log.info("onNext: " + e));

        Thread.currentThread().join();
    }
}
