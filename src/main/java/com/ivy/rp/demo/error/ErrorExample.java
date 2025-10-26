package com.ivy.rp.demo.error;

import reactor.core.publisher.Flux;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.util.Random;

/**
 * 错误处理机制
 */
public class ErrorExample {
    private Random random = new Random();
    public static void main(String[] args) throws InterruptedException {
        // subscribe onError 订阅时可以处理异常
        // onErrorReturn 可以捕获异常，并用一个默认静态值或从一个异常中计算出的值替换它
        // onErrorResume 捕获异常，并执行备用流
        // onErrorMap 捕获异常并转换为另外一个异常

        ErrorExample example = new ErrorExample();
        Flux.just("user-1")
                        .flatMap(user -> example.recommendedBooks(user)
                                // 当出现错误时，重试
                                .retryWhen(Retry.backoff(5, Duration.ofMillis(100)))
                                .timeout(Duration.ofSeconds(3))
                                .onErrorResume(e -> Flux.just("The Martian"))
                        )
                .subscribe(System.out::println,
                        e-> System.out.println("error"+e.getMessage()),
                        ()-> System.out.println("done"));



        Thread.currentThread().join();
    }

    public Flux<String> recommendedBooks(String userId) {
        return Flux.defer(
                ()-> {
                    if (random.nextInt(10) < 7) {
                        return Flux.<String>error(new RuntimeException("Err"))
                                .delaySequence(Duration.ofMillis(100));
                    }else {
                        return Flux.<String>just("Blue Mars", "The Expanse")
                                .delayElements(Duration.ofMillis(50));
                    }
                }
        ).doOnSubscribe(s -> System.out.println("Request for " + userId));
    }
}
