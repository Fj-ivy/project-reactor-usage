package com.ivy.rp.demo.flux;

import reactor.core.publisher.Flux;

// 可以根据原始流指定的键将流分组为多个子流
// 场景：
// 1、按照标签拆分数据
// 2、分组聚合计算
// 3、分组数据转换
// 使用方法
// 1、分组操作：groupBy 生产 GroupedFlux
// 2、子流处理：使用 flatMap 或者 concatMap 等操作符号处理子流
// 注意事项：
// GroupedFlux 是有状态的，尽量保障key稳定，避免生产过多的流，影响性能。
public class GroupedFluxExample {
    public static void main(String[] args) {
        groupByUserId();
    }

    public static void groupByUserId() {

        Flux<Message> messageFlux = Flux.just(
                new Message(1, "Hello"),
                new Message(2, "Hi"),
                new Message(1, "How are you?"),
                new Message(2, "Good morning"),
                new Message(3, "Bye")

        );
        messageFlux.groupBy(Message::getId)
                .flatMap(
                        group -> {
                            Integer userId = group.key();
                            return group.doOnNext(msg -> {
                                        System.out.println("User " + userId + " message: " + msg.getMessage());
                                    }).count()
                                    .map(count -> "User-" + userId + " Has " + count + " messages");
                        }).subscribe(result -> System.out.println("Result:" + result));
    }


    static class Message {
        private Integer id;
        private String message;

        public Message(Integer id, String message) {
            this.id = id;
            this.message = message;
        }

        public Integer getId() {
            return id;
        }

        public String getMessage() {
            return message;
        }
    }
}
