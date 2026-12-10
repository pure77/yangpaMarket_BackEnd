package com.example.yanpaMarket_backend.auction.concurrency;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.yanpaMarket_backend.config.RedissonConfig;
import com.example.yanpaMarket_backend.global.error.ApiException;
import eu.rekawek.toxiproxy.Proxy;
import eu.rekawek.toxiproxy.ToxiproxyClient;
import eu.rekawek.toxiproxy.model.Toxic;
import eu.rekawek.toxiproxy.model.ToxicDirection;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.redisson.Redisson;
import org.redisson.api.RedissonClient;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.toxiproxy.ToxiproxyContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * [무엇] DistributedBidLock을 "진짜 네트워크 장애" 앞에 세운다. 진짜 Redis와 락 사이에 Toxiproxy(네트워크 장애 주입 프록시)를 끼우고
 *   지연(latency)·무응답(timeout)을 건다. 기존 테스트는 mock이나 DEBUG SLEEP으로 "느린 Redis"를 흉내냈지만,
 *   여기서는 실제 TCP 연결 위에서 Redisson 타임아웃·차단기·메모리 락 대기 상한이 함께 어떻게 움직이는지 본다.
 *
 * [왜 숫자가 이렇게인가] 운영 비율을 유지하고 크기만 키웠다(이 PC는 Docker 경유 Redis 왕복이 부하 시 50ms를 넘는다).
 *   차단기 "느림" 기준 100ms &lt; 주입 지연 200ms &lt; Redisson 타임아웃 500ms.
 *   200ms 지연은 응답 방향(downstream)에만 걸지만 요청-응답 왕복이므로 명령 한 번이 200ms 이상 걸린다
 *   → "느리지만 타임아웃은 안 나는" 조건이다. tryLock(성공)은 시간을 안 세고 unlock 시간만 느림으로 센다(DistributedBidLock 주석).
 *
 * [시간 단정은 느슨하게] Windows Docker는 왕복이 흔들린다. 각 단정의 상한은 "기대값의 몇 배"로 잡고 근거를 옆에 적었다.
 *   검증하려는 것은 정밀한 ms가 아니라 "열린 뒤에는 지연과 무관해진다"는 자릿수 차이다.
 */
class DistributedBidLockFaultInjectionTest {

    // Docker 없으면 기존 Redis 테스트(RedisTestSupport)와 같은 메시지로 실패한다(조용히 건너뛰면 장애 대응 테스트가 빠진 채 초록불).
    private static final String DOCKER_REQUIRED =
            "Docker가 실행 중이 아니라 Redis 테스트를 실행할 수 없습니다. Docker Desktop을 켠 뒤 다시 실행하세요.";
    private static final int PROXY_PORT = 8666; // 컨테이너가 기본으로 열어두는 프록시 포트 대역의 첫 번째

    private static final Duration WAIT = Duration.ofMillis(500);
    private static final Duration LEASE = Duration.ofSeconds(3);
    private static final Duration SLOW_CALL = Duration.ofMillis(100);
    private static final Duration OPEN_WAIT = Duration.ofSeconds(1);
    private static final long LATENCY_MS = 200;

    private static Network network;
    private static GenericContainer<?> redis;
    private static ToxiproxyContainer toxiproxy;
    private static Proxy proxy;

    private RedissonClient client;

    @BeforeAll
    static void startContainers() throws Exception {
        if (!DockerClientFactory.instance().isDockerAvailable()) {
            throw new IllegalStateException(DOCKER_REQUIRED);
        }
        network = Network.newNetwork();
        redis = new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
                .withExposedPorts(6379)
                .withNetwork(network)
                .withNetworkAliases("redis");
        toxiproxy = new ToxiproxyContainer(DockerImageName.parse("ghcr.io/shopify/toxiproxy:2.12.0"))
                .withNetwork(network);
        redis.start();
        toxiproxy.start();
        ToxiproxyClient control = new ToxiproxyClient(toxiproxy.getHost(), toxiproxy.getControlPort());
        // 프록시 → 같은 Docker 네트워크의 redis:6379. 락은 이 프록시 포트로만 Redis에 붙는다.
        proxy = control.createProxy("redis", "0.0.0.0:" + PROXY_PORT, "redis:6379");
    }

    @AfterAll
    static void stopContainers() {
        if (toxiproxy != null) toxiproxy.stop();
        if (redis != null) redis.stop();
        if (network != null) network.close();
    }

    @AfterEach
    void cleanUp() throws Exception {
        try {
            // 다음 테스트에 장애가 새지 않게 toxic을 전부 제거한다.
            for (Toxic toxic : proxy.toxics().getAll()) {
                toxic.remove();
            }
            // [락 키 격리] 무응답 toxic은 응답만 막으므로 Redis에는 auction:{id}:lock(lease 3s)이 이미 걸려 있을 수 있다.
            //   프록시를 거치지 않고(컨테이너 안 redis-cli) 지워서 다음 테스트가 남의 키에 막히지 않게 한다. 경매 ID도 테스트마다 다르다.
            redis.execInContainer("redis-cli", "FLUSHALL");
        } finally {
            if (client != null) {
                client.shutdown(); // toxic 제거가 실패해도 클라이언트는 반드시 닫는다
            }
        }
    }

    private CircuitBreaker breaker;

    /** 프록시를 통해 Redis에 붙는 락. 타임아웃·연결 타임아웃 500ms, 대기 500ms, lease 3s, 운영과 같은 차단기 설정. */
    private DistributedBidLock newLock(InMemoryBidLock local) {
        client = Redisson.create(RedissonConfig.config(toxiproxy.getHost(), toxiproxy.getMappedPort(PROXY_PORT), "", 0,
                Duration.ofMillis(500), Duration.ofMillis(500)));
        breaker = CircuitBreaker.of("faultInjection", RedissonConfig.breakerConfig(SLOW_CALL, OPEN_WAIT));
        return new DistributedBidLock(local, client, WAIT, LEASE, breaker);
    }

    /** 호출 한 건의 결과: 걸린 시간, 그 호출이 차단기 건너뛰기였는지, 그 호출이 Redis 장애 폴백이었는지. */
    private record Call(long millis, boolean skipped, boolean fellBack, int value) {
    }

    private Call call(DistributedBidLock lock, long auctionId, int[] counter) {
        LockStats before = lock.stats();
        long start = System.nanoTime();
        int value = lock.executeWithLock(auctionId, () -> ++counter[0]);
        long millis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        LockStats after = lock.stats();
        return new Call(millis, after.breakerSkips() > before.breakerSkips(), after.fallbacks() > before.fallbacks(), value);
    }

    private static long median(List<Long> values) {
        List<Long> sorted = new ArrayList<>(values);
        Collections.sort(sorted);
        return sorted.get(sorted.size() / 2);
    }

    /** 느린 Redis로 만들어 차단기를 연다(시나리오 1·3 공용). 호출 기록을 돌려준다. */
    private List<Call> openBreakerWithLatency(DistributedBidLock lock, long auctionId, int calls, int[] counter) throws Exception {
        proxy.toxics().latency("slow", ToxicDirection.DOWNSTREAM, LATENCY_MS);
        List<Call> history = new ArrayList<>();
        for (int i = 0; i < calls; i++) {
            history.add(call(lock, auctionId, counter));
        }
        return history;
    }

    @Test
    void 느리지만_타임아웃은_안_나면_차단기가_열리고_이후_입찰은_빨라진다() throws Exception {
        DistributedBidLock lock = newLock(new InMemoryBidLock());
        int[] counter = {0};

        List<Call> history = openBreakerWithLatency(lock, 101L, 30, counter);

        List<Call> viaRedis = history.stream().filter(c -> !c.skipped()).toList();
        List<Long> skippedMillis = history.stream().filter(Call::skipped).map(Call::millis).toList();
        System.out.println("[장애주입-1] Redis 거친 호출=" + viaRedis.size() + " 건너뛴 호출=" + skippedMillis.size()
                + " Redis 거친 호출 시간(ms)=" + viaRedis.stream().map(Call::millis).toList()
                + " 건너뛴 호출 중앙값(ms)=" + (skippedMillis.isEmpty() ? -1 : median(skippedMillis))
                + " 상태=" + breaker.getState() + " stats=" + lock.stats());

        assertThat(breaker.getState()).isEqualTo(CircuitBreaker.State.OPEN);
        assertThat(lock.stats().breakerSkips()).isGreaterThan(0);
        assertThat(history).as("차단기가 열려도 입찰 결과는 정상").hasSize(30);
        assertThat(counter[0]).isEqualTo(30);
        assertThat(lock.stats().waitTimeouts()).isZero();
        // [느리지만 타임아웃은 아님] 지연이 Redisson 타임아웃(500ms)을 넘었다면 fallbacks가 생긴다. 0이고 Redis를 거친 호출이 전부
        //   락을 잡았어야(acquired) "느린 Redis" 시나리오가 성립한다.
        assertThat(lock.stats().fallbacks()).as("타임아웃 폴백 없음").isZero();
        assertThat(lock.stats().acquired()).as("Redis 거친 호출은 전부 락 획득").isEqualTo(viaRedis.size());
        // 최소 10건이 모여야 판정(minimumNumberOfCalls=10)하므로 이론상 10건에서 열린다. 첫 연결 지연 등 여유로 12까지 허용.
        assertThat(viaRedis.size()).as("열리기까지 Redis를 거친 호출 수").isLessThanOrEqualTo(12);
        assertThat(skippedMillis).isNotEmpty();
        // 건너뛴 호출은 Redis 왕복이 0이라 수 ms여야 한다. 지연(200ms)의 1/4인 50ms를 상한으로 잡아 Windows 흔들림을 흡수한다.
        assertThat(median(skippedMillis)).as("열린 뒤 호출 중앙값(ms)").isLessThan(50);
    }

    @Test
    void 응답이_없으면_타임아웃_뒤_메모리_락으로_넘어가고_차단기가_열린다() throws Exception {
        DistributedBidLock lock = newLock(new InMemoryBidLock());
        int[] counter = {0};
        // timeout 0 = 연결은 유지하되 응답을 영원히 안 준다(블랙홀). Redisson 타임아웃(500ms)이 먼저 터진다.
        proxy.toxics().timeout("blackhole", ToxicDirection.DOWNSTREAM, 0);

        List<Call> history = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            history.add(call(lock, 102L, counter));
        }

        List<Call> beforeOpen = history.stream().filter(c -> !c.skipped()).toList();
        List<Long> skippedMillis = history.stream().filter(Call::skipped).map(Call::millis).toList();
        System.out.println("[장애주입-2] Redis 거친 호출=" + beforeOpen.size() + " 시간(ms)="
                + beforeOpen.stream().map(Call::millis).toList() + " 건너뛴 호출 시간(ms)=" + skippedMillis
                + " 상태=" + breaker.getState() + " stats=" + lock.stats());

        assertThat(lock.stats().fallbacks()).isGreaterThan(0);
        assertThat(breaker.getState()).isEqualTo(CircuitBreaker.State.OPEN);
        assertThat(counter[0]).as("모든 입찰이 정상 처리").isEqualTo(20);
        assertThat(lock.stats().breakerSkips()).isGreaterThan(0);
        // 열린 뒤 호출은 타임아웃(500ms)을 기다리지 않아야 한다. 상한 150ms = 타임아웃의 30%(수 ms 기대 + 흔들림 여유).
        assertThat(skippedMillis).allSatisfy(ms -> assertThat(ms).isLessThan(150));
    }

    @Test
    void 장애가_풀리면_시험_호출_뒤_차단기가_닫히고_다시_Redis_락을_쓴다() throws Exception {
        DistributedBidLock lock = newLock(new InMemoryBidLock());
        int[] counter = {0};
        openBreakerWithLatency(lock, 103L, 15, counter);
        assertThat(breaker.getState()).as("장애 중 차단기").isEqualTo(CircuitBreaker.State.OPEN);
        long acquiredWhileOpen = lock.stats().acquired();

        // 장애 해소 + 열림 유지 시간(1s)을 넘기는 대기. 200ms 여유 = 1.2s.
        for (Toxic toxic : proxy.toxics().getAll()) {
            toxic.remove();
        }
        Thread.sleep(1200);

        // 반열림: 시험 호출 3건이 정상이면 닫힌다. 여유로 최대 6번까지 호출해 상태를 본다.
        for (int i = 0; i < 6 && breaker.getState() != CircuitBreaker.State.CLOSED; i++) {
            call(lock, 103L, counter);
        }
        call(lock, 103L, counter); // 닫힌 뒤 한 번 더 — Redis 락을 다시 쓰는지 확인
        System.out.println("[장애주입-3] 상태=" + breaker.getState() + " acquired(열림 중)=" + acquiredWhileOpen
                + " acquired(복구 후)=" + lock.stats().acquired() + " stats=" + lock.stats());

        assertThat(breaker.getState()).isEqualTo(CircuitBreaker.State.CLOSED);
        assertThat(lock.stats().acquired()).as("복구 후 Redis 락 사용량").isGreaterThan(acquiredWhileOpen);
    }

    @Test
    void 느린_Redis에서도_같은_경매는_한_번에_하나만_처리되고_대기_상한_안에서_거절된다() throws Exception {
        InMemoryBidLock local = new InMemoryBidLock();
        DistributedBidLock lock = newLock(local);
        proxy.toxics().latency("slow", ToxicDirection.DOWNSTREAM, LATENCY_MS);

        int threads = 16;
        int perThread = 10;
        AtomicInteger inFlight = new AtomicInteger();
        AtomicInteger maxInFlight = new AtomicInteger();
        AtomicInteger succeeded = new AtomicInteger();
        AtomicInteger conflicts = new AtomicInteger(); // 409(ALREADY_BIDDING): 메모리 락 대기 상한이 일한 경우 — 실패가 아니라 집계
        java.util.concurrent.atomic.AtomicLong maxCallMillis = new java.util.concurrent.atomic.AtomicLong();
        int[] counter = {0}; // 비원자 증가: 겹치면 lost update로 합계가 어긋난다
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        List<Future<?>> futures = new ArrayList<>();
        long start = System.nanoTime();
        for (int t = 0; t < threads; t++) {
            futures.add(pool.submit(() -> {
                for (int i = 0; i < perThread; i++) {
                    long callStart = System.nanoTime();
                    try {
                        lock.executeWithLock(104L, () -> {
                            maxInFlight.accumulateAndGet(inFlight.incrementAndGet(), Math::max);
                            int read = counter[0];
                            Thread.onSpinWait();
                            counter[0] = read + 1;
                            inFlight.decrementAndGet();
                            return null;
                        });
                        succeeded.incrementAndGet();
                    } catch (ApiException e) {
                        conflicts.incrementAndGet(); // 다른 예외는 잡지 않는다 → future.get()에서 테스트 실패
                    } finally {
                        maxCallMillis.accumulateAndGet(
                                TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - callStart), Math::max);
                    }
                }
                return null;
            }));
        }
        for (Future<?> f : futures) {
            // 스레드 하나가 멈춘 채 영원히 기다리지 않게 하는 안전망. 아래 전체 상한(30s)과 같다.
            f.get(30, TimeUnit.SECONDS);
        }
        pool.shutdown();
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        System.out.println("[장애주입-4] 성공=" + succeeded + " 409=" + conflicts + " 메모리락 대기초과=" + local.waitTimeouts()
                + " maxInFlight=" + maxInFlight + " 호출최대=" + maxCallMillis + "ms 소요=" + elapsedMs + "ms 상태=" + breaker.getState() + " stats=" + lock.stats());

        assertThat(maxInFlight.get()).as("동시에 임계구역 안에 있던 최대 수").isEqualTo(1);
        assertThat(counter[0]).as("lost update 없음").isEqualTo(succeeded.get());
        assertThat(succeeded.get() + conflicts.get()).isEqualTo(threads * perThread);
        // [409는 여기서 예상된 동작] 차단기가 열리기 전(10건 기록 필요) Redis를 거치는 호출은 락+해제 왕복으로 호출당 약 410ms를 메모리 락 안에서 쓴다.
        //   16스레드가 한 경매에 줄을 서면 줄 끝은 2초 대기 상한을 넘기므로, 상한이 줄을 409로 잘라낸다(스레드가 쌓이지 않는다).
        //   그래서 409가 0건이 아니라, "모든 409는 메모리 락 상한에서 나왔고 Redis 대기 초과는 없다"를 단정한다.
        assertThat(local.waitTimeouts()).as("409는 전부 메모리 락 대기 상한에서").isEqualTo(conflicts.get());
        assertThat(lock.stats().waitTimeouts()).as("Redis 락 대기 초과(409)").isZero();
        // 한 호출의 최대 시간 상한 3s = 메모리 대기 상한 2s + Redis를 거치는 호출 하나(~0.4s) + Windows 변동 여유. 스레드가 쌓이지 않는다는 성질.
        assertThat(maxCallMillis.get()).as("한 호출 최대 시간(ms)").isLessThan(3_000);
        // 상한 30s 근거: 차단기가 열리기 전 10건 × (락 200ms + 해제 200ms) ≈ 4s 후에는 Redis를 건너뛰어 나머지는 즉시 처리된다.
        // 차단기가 안 열린다 해도 160건 × 0.4s = 64s이므로 이 상한은 "차단기가 일한다"는 간접 증거이기도 하다. Windows 변동 여유로 넉넉히.
        assertThat(elapsedMs).as("전체 소요").isLessThan(30_000);
    }
}
