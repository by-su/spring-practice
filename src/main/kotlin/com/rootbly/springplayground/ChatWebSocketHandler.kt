package com.rootbly.springplayground

import com.rootbly.springplayground.model.Message
import com.rootbly.springplayground.model.MessageType
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Component
import org.springframework.web.reactive.socket.WebSocketHandler
import org.springframework.web.reactive.socket.WebSocketSession
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
import reactor.core.publisher.Sinks
import tools.jackson.databind.json.JsonMapper
import java.time.Duration

@Component
class ChatWebSocketHandler(
    private val broker: ChatMessageBroker,
    private val sessionRegistry: SessionRegistry,
    private val jsonMapper: JsonMapper
): WebSocketHandler {

    private val log = LoggerFactory.getLogger(this.javaClass)

    companion object {
        private val HEARTBEAT_INTERVAL = Duration.ofSeconds(10)
    }

    override fun handle(session: WebSocketSession): Mono<Void> {
        log.info("클라이언트 연결: sessionId={}", session.id)

        val scheduleId = 1L
        val userId = 1L

        // 세션 종료 신호 (heartbeat 취소용)
        val sessionClosed = Sinks.empty<Void>()

        // 입장 -> Redis 발행
        sessionRegistry.join(scheduleId = scheduleId, userId = userId)
            .then(Mono.fromRunnable {
                broker.publish(
                    Message(MessageType.JOIN, scheduleId = scheduleId, userId = userId, message = "User ${session.id} has joined the chat")
                )
            })
            .subscribe()

        // Heartbeat: 주기적으로 TTL 갱신. 세션 종료 시 자동 취소
        val heartbeat = Flux.interval(HEARTBEAT_INTERVAL)
            .flatMap { sessionRegistry.heartbeat(scheduleId, userId) }
            .takeUntilOther(sessionClosed.asMono())
            .doOnError { e -> log.warn("Heartbeat 실패: scheduleId={}, userId={}", scheduleId, userId, e) }
            .onErrorComplete()

        // 수신: 클라이언트 메세지 -> Redis 발행
        val receive = session.receive()
            .doOnNext { message ->
                broker.publish(
                    Message(
                        type = MessageType.CHAT,
                        scheduleId = scheduleId,
                        userId = userId,
                        message = "User ${session.id}: ${message.payloadAsText}"
                    )
                )
            }
            .doFinally {
                // complete/error/cancel 모두 처리
                sessionClosed.tryEmitEmpty()
                sessionRegistry.leave(scheduleId = scheduleId, userId = userId)
                    .then(Mono.fromRunnable {
                        broker.publish(
                            Message(
                                type = MessageType.LEAVE,
                                scheduleId = scheduleId,
                                userId = userId,
                                message = "User ${session.id} has left the chat"
                            )
                        )
                    })
                    .doOnError { e -> log.error("세션 종료 처리 실패: scheduleId={}, userId={}", scheduleId, userId, e) }
                    .onErrorComplete()
                    .subscribe()
            }

        // 송신: Redis에서 온 메시지 → 클라이언트로 전달
        val send = session.send(
            broker.subscribe().map { message ->
                session.textMessage(jsonMapper.writeValueAsString(message))
            }
        )

        return Mono.`when`(receive, send, heartbeat)
    }
}
