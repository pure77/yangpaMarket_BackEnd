package com.example.yanpaMarket_backend.user.cache;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.yanpaMarket_backend.config.RedissonConfig;
import com.example.yanpaMarket_backend.support.RedisTestSupport;
import com.github.benmanes.caffeine.cache.Caffeine;
import java.time.Duration;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.redisson.Redisson;
import org.redisson.api.RedissonClient;
import org.springframework.cache.Cache;
import org.springframework.cache.caffeine.CaffeineCache;

/**
 * [무엇] 사용자 요약 캐시 무효화가 Redis Pub/Sub로 "다른 서버"까지 퍼지는지 검증한다.
 *
 * [서버 2대 재현] Spring 컨텍스트 없이 RedissonClient 2개 + Caffeine 캐시 2개로 서버 A·B를 만든다.
 *   각 서버는 운영과 같은 RedissonConfig.config로 같은 Redis 컨테이너에 붙는다(명령 타임아웃만 2초로 넉넉히).
 *
 * [준비 순서] 구독 성공 시 onSubscribe가 캐시를 통째로 비우므로, "비워진 것"을 확인한 뒤에 값을 넣는다.
 *   그래야 뒤에서 값이 사라졌을 때 그게 onSubscribe가 아니라 무효화 메시지 덕분임을 보장할 수 있다.
 */
class UserSummaryCacheInvalidatorTest extends RedisTestSupport {

    private static final Duration WAIT = Duration.ofSeconds(3);

    private RedissonClient clientA;
    private RedissonClient clientB;
    private Cache cacheA;
    private Cache cacheB;
    private UserSummaryCacheInvalidator serverA;
    private UserSummaryCacheInvalidator serverB;

    @BeforeEach
    void setUp() {
        clientA = newClient();
        clientB = newClient();
        cacheA = newCache();
        cacheB = newCache();
        serverA = new UserSummaryCacheInvalidator(cacheA, UserSummaryCacheInvalidator.topicOf(clientA));
        serverB = new UserSummaryCacheInvalidator(cacheB, UserSummaryCacheInvalidator.topicOf(clientB));
    }

    @AfterEach
    void tearDown() {
        clientA.shutdown();
        clientB.shutdown();
    }

    @Test
    void A에서_무효화하면_B의_캐시도_지워지고_다른_키는_남는다() {
        subscribeAndWaitCleared(serverA, cacheA);
        subscribeAndWaitCleared(serverB, cacheB);
        cacheA.put("u1", "옛닉네임");
        cacheB.put("u1", "옛닉네임");
        cacheB.put("u2", "다른사용자");

        serverA.invalidate("u1");

        assertThat(cacheA.get("u1")).as("요청 받은 서버는 Redis와 무관하게 즉시 지운다").isNull();
        assertThat(waitUntil(() -> cacheB.get("u1") == null)).as("다른 서버도 메시지로 지워진다").isTrue();
        assertThat(cacheB.get("u2")).as("다른 사용자 캐시는 건드리지 않는다").isNotNull();
    }

    @Test
    void 구독에_성공하면_기존_캐시를_통째로_비운다() {
        cacheA.put("u1", "끊긴동안의_옛값");

        serverA.ensureSubscribed();

        assertThat(waitUntil(() -> cacheA.get("u1") == null))
                .as("재구독 시점에 비워 끊긴 동안 놓친 무효화를 메운다").isTrue();
    }

    @Test
    void Redis가_없는_서버1대_모드에서는_내_캐시만_지운다() {
        Cache local = newCache();
        UserSummaryCacheInvalidator single = new UserSummaryCacheInvalidator(local, null);
        local.put("u1", "옛닉네임");

        single.ensureSubscribed();       // topic 없음 → 아무것도 안 한다(예외 없음)
        single.invalidate("u1");

        assertThat(local.get("u1")).isNull();
    }

    // ── 도우미 ─────────────────────────────────────────────

    private void subscribeAndWaitCleared(UserSummaryCacheInvalidator server, Cache cache) {
        cache.put("__sentinel__", "x");
        server.ensureSubscribed();
        assertThat(waitUntil(() -> cache.get("__sentinel__") == null)).as("구독 완료(onSubscribe) 대기").isTrue();
    }

    private static RedissonClient newClient() {
        return Redisson.create(RedissonConfig.config(redisHost(), redisPort(), "", 0,
                Duration.ofSeconds(2), Duration.ofSeconds(2)));
    }

    private static Cache newCache() {
        return new CaffeineCache("userSummaryByPublicId", Caffeine.newBuilder().maximumSize(100).build());
    }

    private static boolean waitUntil(BooleanSupplier condition) {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return true;
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        return condition.getAsBoolean();
    }
}
