package com.ivy.rp.demo.log;

import reactor.core.publisher.Flux;

/**
 * @author fangjie33
 * @date 2025/9/7 16:53
 * @description
 */
public class LogExamples {
    public static void main(String[] args) {
        // 将 "MyFlux" 日志器的级别设为 DEBUG

        Flux.range(1, 3)
                .log("MyFlux") // 指定日志名称为 "MyFlux"
                .subscribe();
    }
}
