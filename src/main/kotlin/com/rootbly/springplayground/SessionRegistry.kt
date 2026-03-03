package com.rootbly.springplayground

import org.springframework.data.redis.core.ReactiveRedisTemplate
import org.springframework.stereotype.Component
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
import java.util.stream.Collectors

@Component
class SessionRegistry(
    private val redisTemplate: ReactiveRedisTemplate<String, String>
) {

    fun join(scheduleId: Long, userId: Long): Mono<Long> {
        return redisTemplate.opsForSet()
            .add("schedule:$scheduleId:members", userId.toString())
    }

    fun leave(scheduleId: Long, userId: Long): Mono<Long> {
        return redisTemplate.opsForSet()
            .remove("schedule:$scheduleId:members", userId.toString())
    }

    fun getMembers(scheduleId: Long): Flux<String> {
        return redisTemplate.opsForSet()
            .members("schedule:$scheduleId:members")
    }

    fun getMembersWithCollection(scheduleId: Long): Mono<Set<String>> {
        return redisTemplate.opsForSet()
            .members("schedule:$scheduleId:members")
            .collect(Collectors.toSet())
    }

    fun getMemberCount(scheduleId: String): Mono<Long> {
        return redisTemplate.opsForSet()
            .size("schedule:${scheduleId}:members")
    }
}