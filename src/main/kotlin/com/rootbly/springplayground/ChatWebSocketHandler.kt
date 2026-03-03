package com.rootbly.springplayground

import com.rootbly.springplayground.model.Message
import com.rootbly.springplayground.model.MessageType
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Component
import org.springframework.web.reactive.socket.WebSocketHandler
import org.springframework.web.reactive.socket.WebSocketSession
import reactor.core.publisher.Mono
import tools.jackson.databind.json.JsonMapper

@Component
class ChatWebSocketHandler(
    private val broker: ChatMessageBroker,
    private val jsonMapper: JsonMapper
): WebSocketHandler {


    private val log = LoggerFactory.getLogger(this.javaClass)

    override fun handle(session: WebSocketSession): Mono<Void> {
        log.info("클라이언트 연결: sessionId={}", session.id)

        // 입장 -> Redis 발행
        broker.publish(
            Message(MessageType.JOIN, scheduleId = 1, userId = 1, message = "User ${session.id} has joined the chat")
        )

        // 수신: 클라이언트 메세지 -> Redis 발행
        val receive = session.receive()
            .doOnNext { message ->
                broker.publish(
                    Message(
                        type = MessageType.CHAT,
                        scheduleId = 1,
                        userId = 1,
                        message = "User ${session.id}: ${message.payloadAsText}"
                    )
                )
            }
            .doOnTerminate {
                broker.publish(
                    Message(
                        type = MessageType.LEAVE,
                        scheduleId = 1,
                        userId = 1,
                        message = "User ${session.id} has left the chat"
                    )
                )
            }

        // 송신: Redis에서 온 메시지 → 클라이언트로 전달
        val send = session.send(
            broker.subscribe().map { message ->
                session.textMessage(jsonMapper.writeValueAsString(message))
            }
        )

        return Mono.`when`(receive, send)
    }
}