package com.ivy.rp.demo.flux;

import org.reactivestreams.Subscription;
import reactor.core.CoreSubscriber;
import reactor.core.publisher.Flux;
import reactor.core.publisher.FluxOperator;

import java.util.Objects;
import java.util.function.Predicate;

// FluxOperator 是 Flux 操作符的基类，用于定义操作符
public class FluxOperatorExample {
    public static void main(String[] args) {
        // 1. 正常情况遇到 3 则停止
        Predicate<Integer> predicate = x -> x == 3;
        Flux.range(1, 10)
                .as(flux -> TakeUntilTrueOperator.create(flux, predicate))
                .subscribe(
                        num -> System.out.println("接收: " + num),
                        err -> System.err.println("错误: " + err.getMessage()),
                        () -> System.out.println("流结束")
                );

        // 测试2：包含错误的情况
        System.out.println("\n=== 测试2：错误传播 ===");
        Flux.range(1, 5)
                .concatWith(Flux.error(new RuntimeException("模拟错误")))
                .as(flux -> TakeUntilTrueOperator.create(flux, num -> num == 10)) // 不会触发停止条件
                .subscribe(
                        num -> System.out.println("接收: " + num),
                        err -> System.err.println("错误: " + err.getMessage()),
                        () -> System.out.println("流结束")
                );

        // 测试3：取消操作
        System.out.println("\n=== 测试3：取消操作 ===");
        Flux.range(1, 10)
                .as(flux -> TakeUntilTrueOperator.create(flux, num -> num == 5))
                .subscribe(
                        num -> {
                            System.out.println("接收: " + num);
                            // 收到2后取消订阅
                            if (num == 2) {
                                System.out.println("执行取消操作");
                            }
                        },
                        err -> System.err.println("错误: " + err.getMessage()),
                        () -> System.out.println("流结束")
                );
    }

    public static class TakeUntilTrueOperator<T> extends FluxOperator<T, T> {

        private final Predicate<T> predicate;

        // 构造函数：接收上游流和终止条件
        public TakeUntilTrueOperator(Flux<? extends T> source, Predicate<T> predicate) {
            super(source);
            this.predicate = Objects.requireNonNull(predicate, "条件不能为null");
        }

        @Override
        public void subscribe(CoreSubscriber<? super T> actual) {
            // 注册下游订阅者
            source.subscribe(new TakeUntilTrueSubscriber<>(actual, predicate));
        }

        private static class TakeUntilTrueSubscriber<T> implements CoreSubscriber<T> {
            private final CoreSubscriber<? super T> actual; // 下游订阅者
            private final Predicate<T> predicate; // 终止条件
            private Subscription upstreamSubscription; // 上游的订阅令牌（用户请求/取消数据）
            private volatile boolean done; // 是否已终止（线程安全）

            // 关联
            public TakeUntilTrueSubscriber(CoreSubscriber<? super T> actual, Predicate<T> predicate) {
                this.actual = actual;
                this.predicate = predicate;
            }

            // 初始化订阅关系
            @Override
            public void onSubscribe(Subscription s) {
                // 保存上游的令牌
                this.upstreamSubscription = s;
                // 传递包装后的Subscription给下游
                actual.onSubscribe(new DownstreamSubscription(upstreamSubscription));
                // 初始请求一个元素，启动数据流
                upstreamSubscription.request(1);
            }

            @Override
            public void onNext(T t) {
                if (done) {
                    return;
                }

                // 把元素发给下游
                actual.onNext(t);

                // 检查是否满足结束条件
                if (predicate.test(t)) {
                    done = true;
                    actual.onComplete(); // 通知下游完成
                    upstreamSubscription.cancel(); // 取消上游
                }

                else {
                    // 不满足条件，继续请求下一个元素
                    upstreamSubscription.request(1);
                }
            }

            @Override
            public void onError(Throwable t) {
                if (done) {
                    return;
                }
                done = true;
                actual.onError(t);
            }

            @Override
            public void onComplete() {
                if (done) {
                    return;
                }
                done = true;
                actual.onComplete();
            }

            /**
             * 下游的Subscription代理
             */
            private class DownstreamSubscription implements Subscription {
                // 上游的 Subscription
                private final Subscription upstream;

                DownstreamSubscription(Subscription upstream) {
                    this.upstream = upstream;
                }

                @Override
                public void request(long n) {
                    // 下游请求时不做额外处理，我们会在onNext中主动请求下一个元素
                    // 这样确保即使下游不请求，我们也能继续处理直到满足条件
//                    if (done || n <= 0) {
//                        upstream.cancel();
//                    }
//                    if (n > 0) {
//                        upstream.request(1);
//                    }
                }

                @Override
                public void cancel() {
                    if (!done) {
                        done = true;
                        upstream.cancel();
                    }
                }
            }
        }

        public static <T> TakeUntilTrueOperator<T> create(Flux<? extends T> source, Predicate<T> predicate) {
            return new TakeUntilTrueOperator<>(source, predicate);
        }
    }
}
