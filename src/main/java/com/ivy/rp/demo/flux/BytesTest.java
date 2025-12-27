package com.ivy.rp.demo.flux;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

/**
 * @author fangjie33
 * @date 2025/12/20 00:36
 * @description
 */
public class BytesTest {
    public static void main(String[] args) throws Exception {

        for (int i = 0; i < 2; i++) {
            aa("aaaa" + i);
        }

        Thread.sleep(1000000000);
    }

    public static void aa(String text) {
        Flux.just(text)
                .flatMap(asrText -> flux(asrText))
                // 可以扩展背压操作，防止大数据量导致内存溢出
                .doOnNext(chatResult -> {
                    asyncSendsSpeechText(chatResult);
                })
                .onErrorMap(e -> {

                    return new RuntimeException(e);
                })
                .onErrorResume(e -> {
                    return Flux.empty();
                }).subscribe(System.out::println);

    }

    public static Flux<String> flux(String asrText) {
//        System.out.println("flux");
        return Flux.just(asrText);
    }

    public static void asyncSendsSpeechText(String text) {
        Mono.fromRunnable(() -> {
                    System.out.println(text + "---async");
                }).subscribeOn(Schedulers.boundedElastic())
                .subscribe();
    }

}
