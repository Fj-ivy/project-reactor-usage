package com.ivy.rp.demo.core;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;

public class ErrorExample1 {
    public static void main(String[] args) {
        Flux.range(1, 10)
                .doOnNext(i -> {
                    try {
                        Thread.sleep(1000);
                    } catch (InterruptedException e) {
                        throw new RuntimeException(e);
                    }
                } )
                .timeout(Duration.ofMillis(500))
                .onErrorResume(e -> {
                    System.out.println("超时了");
                    return Mono.empty();
                }).subscribe(i -> System.out.println(i));
    }

//    1
//    超时了
//[ERROR] (parallel-1) Operator called default onErrorDropped - reactor.core.Exceptions$ErrorCallbackNotImplemented: java.util.concurrent.TimeoutException: Did not observe any item or terminal signal within 500ms in 'peek' (and no fallback has been configured)
//    reactor.core.Exceptions$ErrorCallbackNotImplemented: java.util.concurrent.TimeoutException: Did not observe any item or terminal signal within 500ms in 'peek' (and no fallback has been configured)
//    Caused by: java.util.concurrent.TimeoutException: Did not observe any item or terminal signal within 500ms in 'peek' (and no fallback has been configured)
//    at reactor.core.publisher.FluxTimeout$TimeoutMainSubscriber.handleTimeout(FluxTimeout.java:296)
//    at reactor.core.publisher.FluxTimeout$TimeoutMainSubscriber.doTimeout(FluxTimeout.java:281)
//    at reactor.core.publisher.FluxTimeout$TimeoutTimeoutSubscriber.onNext(FluxTimeout.java:420)
//    at reactor.core.publisher.FluxOnErrorReturn$ReturnSubscriber.onNext(FluxOnErrorReturn.java:162)
//    at reactor.core.publisher.MonoDelay$MonoDelayRunnable.propagateDelay(MonoDelay.java:270)
//    at reactor.core.publisher.MonoDelay$MonoDelayRunnable.run(MonoDelay.java:285)
//    at reactor.core.scheduler.SchedulerTask.call(SchedulerTask.java:68)
//    at reactor.core.scheduler.SchedulerTask.call(SchedulerTask.java:28)
}
