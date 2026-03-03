package com.rootbly.springplayground

import com.rootbly.springplayground.model.Message
import org.slf4j.LoggerFactory
import org.springframework.data.redis.connection.ReactiveRedisConnectionFactory
import org.springframework.data.redis.listener.ChannelTopic
import org.springframework.data.redis.listener.ReactiveRedisMessageListenerContainer
import org.springframework.stereotype.Component
import reactor.core.publisher.Flux
import reactor.core.publisher.Sinks
import tools.jackson.databind.ObjectMapper
import java.nio.ByteBuffer
import kotlin.jvm.java

@Component
class ChatMessageBroker(
    private val listenerContainer: ReactiveRedisMessageListenerContainer,
    private val connectionFactory: ReactiveRedisConnectionFactory,
    private val objectMapper: ObjectMapper
) {
    private val log = LoggerFactory.getLogger(javaClass)
    private val topic = ChannelTopic("chat:messages")

    // 로컬 브로드캐스트용 싱크 (이 서버에 접속한 유저들에게 전달)
    private val sink = Sinks.many().multicast().directBestEffort<Message>()

    init {
        listenerContainer
            .receive(topic)
            .doOnNext { redisMessage ->
                val message = objectMapper.readValue(
                    redisMessage.message, Message::class.java
                )
                log.debug("Redis 수신: {}", message)
                sink.tryEmitNext(message)
            }
            .subscribe()
    }

    // 메시지를 Redis에 발행
    fun publish(message: Message) {
        val json = objectMapper.writeValueAsString(message)
        connectionFactory.reactiveConnection
            .pubSubCommands()
            .publish(
                ByteBuffer.wrap(topic.topic.toByteArray()),
                ByteBuffer.wrap(json.toByteArray())
            )
            .subscribe()
    }

    // 이 서버의 유저들이 구독하는 스트림
    fun subscribe(): Flux<Message> = sink.asFlux()
}