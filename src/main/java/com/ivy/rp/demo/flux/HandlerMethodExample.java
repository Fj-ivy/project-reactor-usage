package com.ivy.rp.demo.flux;

import reactor.core.publisher.Flux;

/**
 * @author fangjie33
 * @date 2025/10/26 19:08
 * @description
 */
public class HandlerMethodExample {
    public static void main(String[] args) {
        oneExample();

        Flux.just("abc", "def")
                .handle((a, sink) -> {
                    System.out.println(a);
                    for (char c : a.toCharArray()) {
                        System.out.println("数据 --->" + c);
                        sink.next(String.valueOf(c));
                    }
//                    sink.next(a.toUpperCase());
                }).subscribe(
                        System.out::println,
                        e -> System.out.println("错误" + e)
                );
    }

    public static void oneExample() {
        Flux<Integer> flux = Flux.range(1, 5);
        flux.handle((number, sink) -> {
            if (number % 2 != 0) {
                sink.next("奇数: " + number);
            }
        }).subscribe(
                System.out::println,
                error -> System.err.println("错误：" + error),
                () -> System.out.println("处理完成")
        );
    }
}

/***
 * 在 Project Reactor 中，handle 方法用于对数据中的每个元素进行处理，它允许你灵活地决定如何
 * 处理每个元素（例如：转换、过滤、生成多个元素等），甚至可以通过 SynchronousSink 手动控制元素
 * 的发射、错误和完成信号。
 *
 * <code>
 *     handle 方法接收 BiConsumer<T, SynchronousSink<R> 作为参数，
 *     其中 T 输入类型，R 输出类型
 * </code>
 */