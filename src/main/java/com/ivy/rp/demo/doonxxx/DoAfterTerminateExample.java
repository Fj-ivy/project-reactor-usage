package com.ivy.rp.demo.doonxxx;

import reactor.core.publisher.Flux;

/**
 * @author fangjie33
 * @date 2025/8/23 21:40
 * @description
 */
public class DoAfterTerminateExample {
    public static void main(String[] args) {

        // 正常结束
        Flux.range(1, 10)
                .doAfterTerminate(() -> System.out.println("结束"))
                .subscribe(System.out::println);


        System.out.println("-----------------------\n");

        // 异常结束
        Flux.range(1, 10)
                .doOnNext(i -> {
                    if (i == 2) {
                        throw new RuntimeException("i == 1 异常了");
                    }
                })
                .doAfterTerminate(() -> System.out.println("异常也终止"))
                .subscribe(System.out::println);
    }
}
