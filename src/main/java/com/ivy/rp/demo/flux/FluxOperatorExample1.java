package com.ivy.rp.demo.flux;

import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;
import reactor.core.CoreSubscriber;
import reactor.core.publisher.Flux;
import reactor.core.publisher.FluxOperator;

// FluxOperator 是 Flux 操作符的基类，用于定义操作符
public class FluxOperatorExample1 {
    public static void main(String[] args) {
        Flux.range(1, 3)
                .as(Multiply::new)
                .subscribe(i -> System.out.println("获取数据: " + i),
                        t -> System.out.println("失败：" + t.getMessage()),
                        () -> System.out.println("结束")
                );
    }

    public static class Multiply extends FluxOperator<Integer, Integer> {

        public Multiply(Flux<? extends Integer> source) {
            super(source);
        }

        @Override
        public void subscribe(CoreSubscriber<? super Integer> actual) {

            source.subscribe(new Subscriber<Integer>() {
                private Subscription subscription;

                @Override
                public void onSubscribe(Subscription s) {
                    this.subscription = s;
                    s.request(1);
                }

                @Override
                public void onNext(Integer t) {
                    try {
                        actual.onNext(t * 2);
//                        int x = 1 / 0;
                        subscription.request(1);
                    } catch (Exception e) {
                        onError(e);
                    }
                }

                @Override
                public void onError(Throwable t) {
                    actual.onError(t);
                    if (subscription != null) {
                        subscription.cancel();
                    }
                }

                @Override
                public void onComplete() {
                    actual.onComplete();
                }
            });
        }
    }
}
