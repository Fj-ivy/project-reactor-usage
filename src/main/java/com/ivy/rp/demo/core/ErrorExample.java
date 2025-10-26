package com.ivy.rp.demo.core;

import reactor.core.Exceptions;
import reactor.core.publisher.Flux;

import java.io.IOException;

public class ErrorExample {
    public static void main(String[] args) {
//        bubbleExample();

        unwrapExample();

    }

    public static void bubbleExample() {
        Flux.just(1, 2, 3, 4, 5)
                .doOnNext(i -> System.out.println("处理元素: " + i))
                .map(i -> {
                    // 在处理3的时候抛出异常
                    if (i == 3) {
                        System.out.println("在map中发生异常！");
                        throw new RuntimeException("处理数字3时出错");
                    }
                    return i * 2;
                })
                .doOnNext(i -> System.out.println("map处理后: " + i)) // 异常后不会执行
                .filter(i -> i > 5) // 异常后不会执行
                .doOnError(e -> System.out.println("上游doOnError捕获: " + e.getMessage()))
                .subscribe(
                        result -> System.out.println("订阅者接收: " + result),
                        error -> System.out.println("订阅者onError捕获: " + error.getMessage()),
                        () -> System.out.println("流完成") // 异常后不会执行
                );
    }

    public static void unwrapExample() {
        Flux.just("file.txt")
                .map(filename -> {
                    try {
                        // 模拟抛出受检异常
                        if (filename.contains("file")) {
                            throw new IOException("文件不存在: " + filename);
                        }
                        return "处理成功";
                    } catch (IOException e) {
                        // 受检异常会被包装为ReactiveException
                        throw Exceptions.propagate(e);
                    }
                })
                .doOnError(e -> {
                    // 不解包的情况：获取的是包装后的异常
                    System.out.println("包装后的异常类型: " + e.getClass().getSimpleName()); // ReactiveException

                    // 使用unwrap获取原始异常
                    Throwable original = Exceptions.unwrap(e);
                    System.out.println("原始异常类型: " + original.getClass().getSimpleName()); // IOException
                    System.out.println("原始异常消息: " + original.getMessage()); // 文件不存在: file.txt
                })
                .subscribe(
                        result -> System.out.println(result),
                        error -> {
                            // 订阅者中同样可以解包
                            Throwable rootCause = Exceptions.unwrap(error);
                            if (rootCause instanceof IOException) {
                                System.err.println("处理IO错误: " + rootCause.getMessage());
                            }
                        }
                );
    }
}
