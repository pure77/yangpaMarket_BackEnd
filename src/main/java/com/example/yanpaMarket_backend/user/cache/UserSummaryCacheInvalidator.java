package com.example.yanpaMarket_backend.user.cache;

import com.example.yanpaMarket_backend.common.cache.CacheNames;
import java.util.concurrent.atomic.AtomicBoolean;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RTopic;
import org.redisson.api.RedissonClient;
import org.redisson.api.listener.BaseStatusListener;
import org.redisson.client.codec.StringCodec;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.cache.Cache;
import org.springframework.cache.CacheManager;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

/**
 * [무엇] 사용자 요약 캐시(userSummaryByPublicId)를 "모든 서버"에서 즉시 무효화한다.
 *
 * [왜 필요한가] 이 캐시는 Caffeine(서버 메모리)이라 서버마다 따로 있다. @CacheEvict는 요청을 처리한 서버만 지우므로,
 *   서버 2대 이상이면 다른 서버는 10분 만료까지 옛 닉네임을 쓴다. Redis Pub/Sub로 "지워라" 메시지를 모든 서버에 뿌린다.
 *
 * [흐름]
 *   서비스가 UserCacheEvictEvent 발행 → 커밋 후 invalidate(publicId)
 *     ① 내 서버 Caffeine evict (Redis 상태와 무관하게 반드시 된다)
 *     ② Redis 토픽 "cache:userSummary:evict"에 publicId 발행(비동기)
 *     → 모든 서버(나 포함)의 구독 리스너가 각자 evict. 두 번 지워도 무해하다.
 *
 * [Pub/Sub의 구멍과 메우는 법]
 *   - 메시지는 보내고 끝이라, Redis와 끊긴 동안 온 메시지는 사라진다.
 *     → 구독(재구독 포함) 시점마다 캐시를 통째로 비운다(onSubscribe). 놓친 메시지가 있어도 이후엔 DB에서 새로 읽는다.
 *   - 발행 자체가 실패하면(Redis 장애) 다른 서버는 CacheConfig의 10분 만료(expireAfterWrite)로 반영된다. 그래서 만료는 유지한다.
 *
 * [서버 1대 모드] app.bid.lock.distributed.enabled=false면 RedissonClient 빈이 없다 → topic=null, 내 서버만 지운다.
 *
 * [입찰 경로 영향 없음] 읽기(UserLookupService.findSummaryByPublicId)는 그대로 서버 메모리에서 한다.
 */
@Slf4j
@Component
public class UserSummaryCacheInvalidator {

    static final String TOPIC = "cache:userSummary:evict";

    private final Cache cache;
    private final RTopic topic;                                          // null = 서버 1대 모드
    private final AtomicBoolean subscribed = new AtomicBoolean(false);   // 구독 시도 중이거나 성공함

    @Autowired
    public UserSummaryCacheInvalidator(CacheManager cacheManager, ObjectProvider<RedissonClient> redisson) {
        this(cacheManager.getCache(CacheNames.USER_SUMMARY_BY_PUBLIC_ID), topicOf(redisson.getIfAvailable()));
    }

    /** 테스트용: Spring 없이 캐시와 토픽을 직접 넣어 "서버 2대"를 만든다. */
    UserSummaryCacheInvalidator(Cache cache, RTopic topic) {
        this.cache = cache;
        this.topic = topic;
    }

    /** StringCodec: 기본 코덱(Kryo) 대신 평문이라 redis-cli MONITOR/SUBSCRIBE로 메시지를 그대로 읽을 수 있다. */
    static RTopic topicOf(RedissonClient client) {
        return client == null ? null : client.getTopic(TOPIC, StringCodec.INSTANCE);
    }

    /**
     * 커밋 후에만 지운다. 커밋 전에 지우면 다른 서버가 그 틈에 옛 값을 DB에서 다시 읽어 캐시에 넣는다.
     * fallbackExecution: 트랜잭션 밖에서 발행돼도 버리지 않고 바로 실행한다.
     */
    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT, fallbackExecution = true)
    public void on(UserCacheEvictEvent event) {
        invalidate(event.publicId());
    }

    public void invalidate(String publicId) {
        cache.evict(publicId);                                              // ① 내 서버
        if (topic == null) {
            return;
        }
        topic.publishAsync(publicId).whenComplete((receivers, ex) -> {      // ② 다른 서버
            if (ex != null) {
                log.warn("사용자 캐시 무효화 발행 실패 publicId={} → 다른 서버는 10분 만료로 반영", publicId, ex);
            }
        });
    }

    /**
     * [구독] 비동기로 걸고, 실패하면 30초 뒤 다시 시도한다(시작 직후 1회 + 이후 주기 확인, 성공하면 아무것도 안 한다).
     *   - 동기 addListener를 쓰면 시작 시 Redis가 없을 때 앱이 안 뜬다 → RedissonConfig의 "Redis 없어도 뜬다" 원칙 위반.
     *   - 한 번 성공하면 Redis 재시작 후 재구독은 Redisson이 알아서 한다. 그때도 onSubscribe가 불려 캐시를 비운다.
     *   - 실패하면 걸린 리스너를 모두 떼고 다시 시도한다(상태 리스너만 붙고 메시지 리스너가 실패한 반쪽 상태 방지).
     */
    @Scheduled(fixedDelay = 30_000)
    public void ensureSubscribed() {
        if (topic == null || !subscribed.compareAndSet(false, true)) {
            return;
        }
        topic.addListenerAsync(new BaseStatusListener() {
                    @Override
                    public void onSubscribe(String channel) {
                        cache.clear();      // 끊긴 동안 놓친 무효화 메시지를 "전부 비우기"로 메운다
                    }
                })
                .thenCompose(id -> topic.addListenerAsync(String.class, (channel, publicId) -> cache.evict(publicId)))
                .whenComplete((id, ex) -> {
                    if (ex != null) {
                        log.warn("사용자 캐시 무효화 구독 실패, 30초 뒤 재시도", ex);
                        topic.removeAllListenersAsync().whenComplete((v, ignored) -> subscribed.set(false));
                    }
                });
    }
}
