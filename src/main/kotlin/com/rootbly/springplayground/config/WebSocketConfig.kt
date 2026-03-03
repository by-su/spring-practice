package com.rootbly.springplayground.config

import com.rootbly.springplayground.ChatWebSocketHandler
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.web.reactive.HandlerMapping
import org.springframework.web.reactive.handler.SimpleUrlHandlerMapping
import org.springframework.web.reactive.socket.server.support.WebSocketHandlerAdapter

@Configuration
class WebSocketConfig {

    companion object {
        const val HIGHEST_PRIORITY = -1
    }

    @Bean
    fun webSocketHandlerMapping(chatHandler: ChatWebSocketHandler): HandlerMapping {
        val map = mapOf("/ws/chat" to chatHandler)
        return SimpleUrlHandlerMapping(map, HIGHEST_PRIORITY) // -1은 우선순위 (높을수록 먼저 매칭)
    }

    @Bean
    fun webSocketHandlerAdapter(): WebSocketHandlerAdapter {
        return WebSocketHandlerAdapter()
    }
}