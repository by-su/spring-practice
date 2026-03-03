package com.rootbly.springplayground.model

import com.fasterxml.jackson.annotation.JsonFormat
import java.time.LocalDateTime

data class Message(
    val type: MessageType,
    val scheduleId: Long,
    val userId: Long,
    val message: String,
    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    val timestamp: LocalDateTime = LocalDateTime.now()
) {
}

enum class MessageType {
    CHAT, JOIN, LEAVE
}