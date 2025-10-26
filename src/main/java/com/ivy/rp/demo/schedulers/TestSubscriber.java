package com.ivy.rp.demo.schedulers;

import org.reactivestreams.Subscription;
import reactor.core.publisher.BaseSubscriber;
import reactor.core.publisher.Flux;

public class TestSubscriber {
    public static void main(String[] args) {
        SampleSubscriber<Integer> sampleSubscriber = new SampleSubscriber<>();
        Flux.range(1, 4).subscribe(sampleSubscriber);

        Flux.range(1,10)
                .doOnRequest(System.out::println)
                .subscribe(new BaseSubscriber<Integer>() {
                    @Override
                    protected void hookOnSubscribe(Subscription subscription) {
                        request(1);
                    }

                    @Override
                    protected void hookOnNext(Integer value) {
                        System.out.println("Cancelling after having received " + value);
                        cancel();
                    }
                });
    }
}
