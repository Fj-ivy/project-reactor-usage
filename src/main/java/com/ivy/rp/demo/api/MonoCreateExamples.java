package com.ivy.rp.demo.api;

import org.reactivestreams.Subscription;
import reactor.core.publisher.Mono;

import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

/**
 * @author fangjie33
 * @date 2025/8/28 23:58
 * @description
 */
public class MonoCreateExamples {

    // 1、基本用法：手动发射一个值，无法实现连续发送多个元素
    // 如果多次调用 success 方法，只有第一个生效， 如果发送多个元素使用 Flux.create
    public static Mono<String> basicExample() {
        return Mono.create(sink -> {
            try {
//                sink.success("hello Mono#create()");
                int i = 1 / 0;
            } catch (Exception e) {
                sink.error(e);
            }
        });
    }

    // 2、将回调 API 转换为响应式类型
    public static Mono<String> callbackApiExample() {
        return Mono.create(sink -> {
            // 回调 API
            callbackApi(result -> {
                if (result.startsWith("Error")) {
                    sink.error(new RuntimeException(result));
                } else {
                    sink.success(result);
                }
            });
        });
    }

    // 模拟一个回调式API
    private static void callbackApi(Consumer<String> callback) {
        new Thread(() -> {
            try {
                // 模拟耗时操作
                Thread.sleep(500);
                // 模拟成功结果
//                callback.accept("Operation completed successfully");
                // 模拟错误结果
                callback.accept("Error: Something went wrong");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                callback.accept("Error: Operation interrupted");
            }
        }).start();
    }

    // 3、将 CompleteFuture 转换为响应式类型
    public static Mono<Integer> fromCompleteFutureExample() {
        CompletableFuture<Integer> completableFuture = CompletableFuture.supplyAsync(() -> {
            // 模拟异步计算
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            }
            return 42;
        });

        return Mono.create(sink -> {
            completableFuture.whenComplete(
                    (result, error) -> {
                        if (error != null) {
                            sink.error(error);
                        } else {
                            sink.success(result);
                        }
                    });
            // 添加取消逻辑
            sink.onCancel(completableFuture::isCancelled);
        });
    }


    public static void main(String[] args) throws InterruptedException {
//        basicExample()
//                .subscribe(
//                        data -> System.out.println("Received data: " + data),
//                        e -> System.err.println("Error: " + e.getMessage()),
//                        () -> System.out.println("Done")
//                );

//        callbackApiExample()
//                .subscribe(
//                        data -> System.out.println("Received data: " + data),
//                        e -> System.err.println("Error: " + e.getMessage()),
//                        () -> System.out.println("Done")
//                );

//        fromCompleteFutureExample()
//                .subscribe(
//                        data -> System.out.println("Received data: " + data),
//                        e -> System.err.println("Error: " + e.getMessage()),
//                        () -> System.out.println("Done")
//                );
//
//        // 等待异步操作完成
//        Thread.sleep(2000);

        // 自动关闭，仅会执行 onDispose 方法
//        resourceExample()
//                .subscribe(
//                        data -> System.out.println("Received data: " + data),
//                        e -> System.err.println("Error: " + e.getMessage()),
//                        () -> System.out.println("Done")
//                );

        // cancel 的时候，则 onCancel 和 onDispose 都会执行
        resourceExample()
                .doOnSubscribe(Subscription::cancel)
                .subscribe(
                        data -> System.out.println("Received data: " + data),
                        e -> System.err.println("Error: " + e.getMessage()),
                        () -> System.out.println("Done")
                );

        // 等待异步操作完成
        Thread.sleep(2000);
    }

    // 数据库连接
    static class DatabaseConnection {
        public void open() {
            System.out.println("Opening database connection...");
        }

        public String query(String sql) {
            System.out.println("Executing SQL query: " + sql);
            return "Query result";
        }

        public void close() {
            System.out.println("Closing database connection...");
        }
    }

    // 处理
    public static Mono<String> resourceExample() {
        // 模拟一个需要关闭的资源
        DatabaseConnection connection = new DatabaseConnection();
        connection.open();

        return Mono.create(sink -> {
            // onRequest 方法触发时机
            // 当订阅者调用 request(n) 方法时，onRequest 方法会被调用，其中 n 表示请求的元素数量。
            // 或者通过操作符触发，如 onSubscribe() 默认请求无数数据。
            // 为什么在 onRequest 中执行？？
            // 这是响应式编程 “懒加载”思想，直到订阅者明确请求时，才会执行数据库操作
            // 并不会提前执行，浪费资源！！！！
            sink.onRequest(n -> {
                try {
                    String result = connection.query("SELECT * FROM users LIMIT 1");
                    sink.success(result);
                } catch (Exception e) {
                    sink.error(e);
                }
            });
            // 当流被取消时，关闭数据库连接
            sink.onCancel(() -> {
                System.out.println("onCancel...");
                connection.close();
            });

            // 无论如何终止都关闭资源
            sink.onDispose(() -> {
                System.out.println("onDispose...");
                connection.close();
            });
        });
    }
}
