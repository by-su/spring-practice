package com.rootbly.springplayground

import org.springframework.data.redis.core.ReactiveRedisTemplate
import org.springframework.data.redis.core.ScanOptions
import org.springframework.stereotype.Component
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
import java.time.Duration

@Component
class SessionRegistry(
    private val redisTemplate: ReactiveRedisTemplate<String, String>
) {
    companion object {
        val SESSION_TTL: Duration = Duration.ofSeconds(30)
    }

    private fun memberKey(scheduleId: Long, userId: Long) = "schedule:$scheduleId:member:$userId"

    fun join(scheduleId: Long, userId: Long): Mono<Boolean> {
        return redisTemplate.opsForValue()
            .set(memberKey(scheduleId, userId), "1", SESSION_TTL)
    }

    fun leave(scheduleId: Long, userId: Long): Mono<Long> {
        return redisTemplate.delete(memberKey(scheduleId, userId))
    }

    fun heartbeat(scheduleId: Long, userId: Long): Mono<Boolean> {
        return redisTemplate.expire(memberKey(scheduleId, userId), SESSION_TTL)
    }

    fun getMembers(scheduleId: Long): Flux<String> {
        val pattern = "schedule:$scheduleId:member:*"
        return redisTemplate.scan(ScanOptions.scanOptions().match(pattern).build())
            .map { key -> key.substringAfterLast(":") }
    }

    fun getMemberCount(scheduleId: Long): Mono<Long> {
        val pattern = "schedule:$scheduleId:member:*"
        return redisTemplate.scan(ScanOptions.scanOptions().match(pattern).build())
            .count()
    }
}
