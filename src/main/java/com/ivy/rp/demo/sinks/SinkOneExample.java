package com.ivy.rp.demo.sinks;

import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

/**
 * @author fangjie33
 * @date 2025/10/27 11:03
 * @description
 */
public class SinkOneExample {
    private static final Sinks.One<String> sink = Sinks.one();

    public static void main(String[] args) {

        // 转换为 Mono 供响应式消费
        Mono<String> resultMono = sink.asMono();
        resultMono.subscribe(
                data -> System.out.println("Received: " + data),
                error -> System.err.println("Error: " + error)
        );


        someAsyncOperation(new Result("你好", null));
    }


    // 桥接非响应式代码与响应式流
    public static void someAsyncOperation(Result result) {
        if (result.isSuccess()) {
            sink.tryEmitValue(result.getData());
        } else {
            sink.tryEmitError(result.getError());
        }
    }

    private static class Result {
        private final String data;
        private final Throwable error;

        public Result(String data, Throwable error) {
            this.data = data;
            this.error = error;
        }

        public boolean isSuccess() {
            return error == null;
        }

        public String getData() {
            return data;
        }

        public Throwable getError() {
            return error;
        }
    }
}
