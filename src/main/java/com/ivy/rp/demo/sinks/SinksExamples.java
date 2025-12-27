package com.ivy.rp.demo.sinks;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

public class SinksExamples {
    public static void main(String[] args) throws InterruptedException {
//        SinkOneExample()
//                .subscribe(
//                        value -> System.out.println("Received: " + value),
//                        e -> System.err.println("Error: " + e.getMessage()),
//                        () -> System.out.println("Sink.One 完成")
//                );
//
//        Flux<Integer> flux = sinkManyUnicastExample();
//        flux.subscribe(value -> System.out.println("订阅者1: Received value " + value),
//                e -> System.err.println("订阅者1: Error: " + e.getMessage()),
//                () -> System.out.println("订阅者1: Sink.Many 完成"));
//
//        // 无法订阅
//        flux.subscribe(value -> System.out.println("订阅者2: Received value " + value),
//                e -> System.err.println("订阅者2: Error: " + e.getMessage()),
//                () -> System.out.println("订阅者2: Sink.Many 完成"));
//
//        Thread.sleep(1500);

        Flux<String> stringFlux = sinkManyMulticastExample();

        stringFlux.subscribe(value -> System.out.println("订阅者1: Received value " + value),
                e -> System.err.println("订阅者1: Error: " + e.getMessage()),
                () -> System.out.println("订阅者1: Sink.Many 完成"));

//        stringFlux.subscribe(value -> System.out.println("订阅者2: Received value " + value),
//                e -> System.err.println("订阅者2: Error: " + e.getMessage()),
//                () -> System.out.println("订阅者2: Sink.Many 完成"));

//        Flux<Long> replayflux = sinkReplayExample();
//        replayflux.subscribe(System.out::println);
//        Thread.sleep(2000);
//        replayflux.subscribe(System.out::println);

    }

    public static Mono<String> SinkOneExample() {
        // 创建一个只能发送单个元素的Sink
        Sinks.One<String> sink = Sinks.one();

        new Thread(() -> {
            try {
                Thread.sleep(1000);

                sink.tryEmitValue("Hello from Sink.One");
            } catch (InterruptedException e) {
                //
                Thread.currentThread().interrupt();
                sink.tryEmitError(e);
            }
        }).start();
        return sink.asMono();
    }

    // Sink.Many.unicast 示例 - 单订阅者多元素
    public static Flux<Integer> sinkManyUnicastExample() {
        Sinks.Many<Integer> sink = Sinks.many()
                .unicast().onBackpressureBuffer();
        new Thread(() -> {
            try {
                Thread.sleep(1000);
                for (int i = 0; i < 10; i++) {
                    Sinks.EmitResult result = sink.tryEmitNext(i);
                    if (result.isFailure()) {
                        System.out.println("发送失败: " + result);
                    }
                }
                sink.tryEmitComplete();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                sink.tryEmitError(e);
            }
        }).start();

        // 将Sink转换Flux供订阅
        return sink.asFlux();
    }

    public static Flux<String> sinkManyMulticastExample() {
        Sinks.Many<String> sink = Sinks.many().multicast().onBackpressureBuffer();
        new Thread(() -> {
            String[] messages = {"First", "Second", "Third", "Fourth", "Fifth", "Sixth"};
            for (String message : messages) {
                try {
                    Thread.sleep(100);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    sink.tryEmitError(e);
                }
                sink.tryEmitNext(message);
            }
            sink.tryEmitComplete();
        }).start();

        return sink.asFlux();
    }

    public static Flux<Long> sinkReplayExample() {
        Sinks.Many<Long> sink = Sinks.many().replay().limit(3);
        new Thread(() -> {
            try {
                for (long i = 0; i < 10; i++) {
                    Thread.sleep(300);
                    sink.tryEmitNext(i);
                }
                sink.tryEmitComplete();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                sink.tryEmitError(e);
            }
        }).start();
        return sink.asFlux();
    }
}
