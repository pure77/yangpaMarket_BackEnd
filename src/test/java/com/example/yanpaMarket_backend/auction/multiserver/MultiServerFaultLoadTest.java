package com.example.yanpaMarket_backend.auction.multiserver;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

import com.example.yanpaMarket_backend.auction.concurrency.BidLock;
import com.example.yanpaMarket_backend.auction.concurrency.DistributedBidLock;
import com.example.yanpaMarket_backend.auction.concurrency.InMemoryBidLock;
import com.example.yanpaMarket_backend.auction.concurrency.LockStats;
import com.example.yanpaMarket_backend.auction.domain.Auction;
import com.example.yanpaMarket_backend.auction.domain.AuctionCategory;
import com.example.yanpaMarket_backend.auction.domain.AuctionItemCondition;
import com.example.yanpaMarket_backend.auction.precheck.BidPriceGuard;
import com.example.yanpaMarket_backend.auction.precheck.BidRedisKeys;
import com.example.yanpaMarket_backend.auction.precheck.GuardStats;
import com.example.yanpaMarket_backend.auction.precheck.RedisBidPriceGuard;
import com.example.yanpaMarket_backend.auction.repository.AuctionRepository;
import com.example.yanpaMarket_backend.common.util.PublicIdGenerator;
import com.example.yanpaMarket_backend.security.JwtProvider;
import com.example.yanpaMarket_backend.support.multiserver.MultiServerClient;
import com.example.yanpaMarket_backend.support.multiserver.MultiServerClient.BidResult;
import com.example.yanpaMarket_backend.support.multiserver.MultiServerTestSupport;
import com.example.yanpaMarket_backend.support.multiserver.ServerHandle;
import com.example.yanpaMarket_backend.user.domain.User;
import com.example.yanpaMarket_backend.user.domain.UserStatus;
import com.example.yanpaMarket_backend.user.repository.UserRepository;
import eu.rekawek.toxiproxy.Proxy;
import eu.rekawek.toxiproxy.ToxiproxyClient;
import eu.rekawek.toxiproxy.model.Toxic;
import eu.rekawek.toxiproxy.model.ToxicDirection;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.toxiproxy.ToxiproxyContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * [무엇] 서버 2대에 입찰 부하를 주는 도중에 Redis 장애(지연 또는 무응답)를 켰다 끄고, 구간(정상 → 장애 → 복구)별로 무엇이 달라지는지 잰다.
 *   Redis 앞에 Toxiproxy를 두고 서버 A·B가 모두 프록시 주소로 붙는다 — 사전 거절(Lettuce)과 분산 락(Redisson) 둘 다 프록시를 거친다.
 *
 * [왜 MultiServerLoadTest를 확장하지 않고 새 클래스인가] 기존 테스트는 "사전 거절 켬/끔 × 경매 수 × 읽는 시점" 구간을 서버를 새로 띄우며 반복하고,
 *   공용 RedisTestSupport의 Redis(프록시 없음)와 MySQL 쿼리 수 비교 표가 목적이다. 여기는 서버 한 쌍을 한 번만 띄워 60초 한 흐름 안에서
 *   시간 구간별 집계를 하고, 컨테이너 구성(Network + Toxiproxy)도 다르다. 기존 흐름에 끼워 넣으면 분기가 뒤섞여 기존 기준선 측정을 해칠 수 있어,
 *   준비 코드(경매·입찰자 생성, 입찰 루프)만 같은 방식으로 따로 두었다. 서버 기동·클라이언트는 support 클래스를 그대로 쓴다.
 *
 * [타임라인] 구간 길이 P초(기본 20): 0~P 정상 / P~2P 장애 / 2P~3P 복구. 장애는 타이머가 정해진 시각에 toxic을 걸고 뗀다.
 *   - 응답은 "보낸 시각"이 속한 구간으로 센다(장애 중 보냈다가 복구 후 돌아온 응답도 장애 구간).
 *   - 락·가드 카운터는 구간 경계 시각의 스냅샷 차이다. 경계에 걸친 요청이 있어 응답 집계와 몇 건 어긋날 수 있다(처리 중이던 요청).
 *
 * [장애 종류] latency: 응답 방향(downstream)에 지연을 건다. 기본 300ms = 차단기 느림 기준 200ms &lt; 지연 &lt; Redis 타임아웃 500ms (느리지만 타임아웃은 아님).
 *   timeout: 응답 방향의 toxic이 "응답만" 붙잡는다 — 요청은 Redis에 도착해 명령은 실제로 실행된다(락이 잡히거나 record가 적용될 수 있음).
 *   즉 연결 단절이 아니라 "응답 유실" 장애다. 클라이언트는 타임아웃 → 메모리 락 폴백 → 차단기 순으로 반응한다.
 *
 * [값 크기 — 확대 값 vs 운영 값] 기본값(타임아웃 500ms / 느림 기준 200ms / 지연 300ms)은 이 PC의 Docker 왕복이 느려서 Redis 시간만 운영의 약 10배로 키운 것이다.
 *   트랜잭션 시간·요청 도착 간격은 그대로이므로 Redis 구간이 상대적으로 훨씬 커져, 차단기가 열리기 전의 직렬 구간(메모리 락 안에서 Redis 왕복 2번 × 10건)이
 *   실제보다 크게 부풀어 장애 구간이 과장된다. 운영 값으로 다시 재려면 -Dmultiserver.load.fault.redisTimeout=50ms -Dmultiserver.load.fault.slowCall=30ms
 *   -Dmultiserver.load.fault.latencyMs=40 을 준다(리포트 머리말에 실제 적용 값이 찍힌다).
 *
 * [정합성 — 실패로 보는 것]
 *   1) 500·IO 오류 등 예상 밖 응답이 있으면 실패. 2) DB 입찰 수 합계 == 201 응답 수(장애 중에도 중복·누락 없음).
 *   3) Redis 사본 가격 &lt;= DB 현재가 — Redis가 DB보다 높으면 유효한 입찰을 잘못 거절하게 되므로 장애 중에도 절대 깨지면 안 된다.
 *   4) Redis == DB는 "복구 구간 record 실패가 0이고 복구 구간에 201이 있었을 때"만 단정한다.
 *      [왜] 장애 중 record(afterCommit, 실패는 삼킴)가 실패하면 Redis가 DB보다 낮게 남는다(RedisBidPriceGuard 설계: "덜 거절할 뿐 틀리지 않는다").
 *      다음 성공 입찰의 record가 단조 증가 Lua로 바로잡는다. 복구 구간 마지막 record까지 성공했다면 같아야 한다.
 *      record가 복구 구간에도 실패했으면 단정하지 않고 리포트에만 남긴다. 그때도 위 3)은 지킨다.
 *
 * [관찰(리포트 판정, 단정 아님)] 장애 구간 breakerSkips &gt; 0, 장애 구간 응답 최대 &lt; 2.5s(대기 상한 2s + 여유), 복구 구간에 분산 락 잡음 재개.
 *   또 한 경매에 100명이 몰려서, 차단기가 열리기 전(Redis를 거치는 호출이 느린 동안)에는 메모리 락 대기 상한(2s)에 걸려 409가 날 수 있다 — 예상된 동작이다.
 *
 * [실행] 평소엔 건너뛴다.
 *   ./gradlew.bat test --tests "com.example.yanpaMarket_backend.auction.multiserver.MultiServerFaultLoadTest" -Dmultiserver.load=true -Dmultiserver.load.fault=latency
 *   fault=latency|timeout, 구간 길이 -Dmultiserver.load.fault.phaseSeconds=20, 입찰자 수 -Dmultiserver.load.bidders=100, 생각 시간 -Dmultiserver.load.thinkMillis=3000
 *   리포트: build/reports/multiserver/multi-server-fault-{fault}-{시각}.txt
 */
@EnabledIfSystemProperty(named = "multiserver.load", matches = "true")
@EnabledIfSystemProperty(named = "multiserver.load.fault", matches = "latency|timeout")
class MultiServerFaultLoadTest {

    private static final long INCREMENT = 10_000L;
    private static final long START_PRICE = 10_000L;
    private static final int PROXY_PORT = 8666;
    private static final long MAX_LATENCY_VERDICT_MS = 2_500;
    private static final String[] PHASE_NAMES = {"정상", "장애", "복구"};

    private final String fault = System.getProperty("multiserver.load.fault");
    // [값을 바꿀 수 있게] 기본값은 이 PC용 확대 값(Redis 시간만 운영의 10배 안팎): Redis 타임아웃 500ms / 차단기 느림 기준 200ms / 주입 지연 300ms.
    //   운영 값(50ms / 30ms / 40ms)으로도 돌릴 수 있다. 비율은 "느림 기준 < 주입 지연 < 타임아웃"을 유지해야 latency 시나리오가 성립한다.
    private final String redisTimeout = System.getProperty("multiserver.load.fault.redisTimeout", "500ms");
    private final String slowCall = System.getProperty("multiserver.load.fault.slowCall", "200ms");
    private final long latencyMs = Long.getLong("multiserver.load.fault.latencyMs", 300L);
    private final int phaseSeconds = Integer.getInteger("multiserver.load.fault.phaseSeconds", 20);
    private final int bidders = Integer.getInteger("multiserver.load.bidders", 100);
    private final int thinkMillis = Integer.getInteger("multiserver.load.thinkMillis", 3000);

    private final StringBuilder report = new StringBuilder();

    /** 응답 한 건: 보낸 구간(0~2), 상태(-1 = IO 오류), 코드, 걸린 시간(마이크로초). */
    private record Sample(int phase, int status, String code, long micros) {
    }

    /** 경계 시각의 카운터 합(서버 A+B). */
    private record Snapshot(LockStats lock, long memoryLockTimeouts, GuardStats guard) {
    }

    @Test
    void 부하_중_Redis_장애를_켰다_끄면_구간별로_어떻게_달라지나() throws Exception {
        if (!DockerClientFactory.instance().isDockerAvailable()) {
            throw new IllegalStateException(MultiServerTestSupport.class.getSimpleName() + ": Docker Desktop을 켠 뒤 다시 실행하세요.");
        }
        line("━━ 서버 2대 부하 + Redis 장애 주입 ━━ " + LocalDateTime.now().withNano(0));
        line(String.format("장애=%s%s, 구간 %d초×3 (정상/장애/복구), 입찰자 %d명 (A·B 절반씩), 경매 1건, 생각 시간 %d~%dms, 가격 읽는 시점 send, 분산 락 켬, 사전 거절 켬\n유효 값: Redis 타임아웃 %s / 차단기 느림 기준 %s / 주입 지연 %s",
                fault, "latency".equals(fault) ? " " + latencyMs + "ms" : " (응답 유실)", phaseSeconds, bidders,
                thinkMillis / 2, thinkMillis * 2, redisTimeout, slowCall,
                "latency".equals(fault) ? latencyMs + "ms" : "(해당 없음)"));

        Network network = Network.newNetwork();
        GenericContainer<?> redis = new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
                .withExposedPorts(6379).withNetwork(network).withNetworkAliases("redis");
        ToxiproxyContainer toxiproxy = new ToxiproxyContainer(DockerImageName.parse("ghcr.io/shopify/toxiproxy:2.12.0"))
                .withNetwork(network);
        ServerHandle a = null;
        ServerHandle b = null;
        try {
            redis.start();
            toxiproxy.start();
            Proxy proxy = new ToxiproxyClient(toxiproxy.getHost(), toxiproxy.getControlPort())
                    .createProxy("redis", "0.0.0.0:" + PROXY_PORT, "redis:6379");
            // 서버는 이 JVM(호스트)에서 돌므로 네트워크 별칭이 아니라 프록시의 매핑 포트로 붙는다.
            String proxyHost = toxiproxy.getHost();
            int proxyPort = toxiproxy.getMappedPort(PROXY_PORT);

            a = MultiServerTestSupport.startServer("A", "create", proxyHost, proxyPort, true, serverOverrides());
            b = MultiServerTestSupport.startServer("B", "validate", proxyHost, proxyPort, true, serverOverrides());
            runScenario(a, b, proxy, redis);
        } finally {
            // [원래 실패를 가리지 않는다] 정리·리포트 쓰기가 예외를 던져도 본문의 단정 실패가 사라지면 안 되므로 각각 잡아 로그만 남긴다.
            ServerHandle lastB = b; // 람다에서 쓰려면 사실상 final이어야 한다
            ServerHandle lastA = a;
            quietly(() -> { if (lastB != null) lastB.close(); });
            quietly(() -> { if (lastA != null) lastA.close(); });
            quietly(toxiproxy::stop);
            quietly(redis::stop);
            quietly(network::close);
            quietly(this::writeReport);
        }
    }

    private interface Cleanup {
        void run() throws Exception;
    }

    private static void quietly(Cleanup cleanup) {
        try {
            cleanup.run();
        } catch (Exception e) {
            System.err.println("[정리 중 오류 — 무시] " + e);
        }
    }

    /** 서버 기본값(타임아웃 500ms / 느림 기준 200ms)을 이 테스트에서 고른 값으로 바꾼다. 다른 테스트의 기본값은 그대로다. */
    private Map<String, String> serverOverrides() {
        return Map.of("spring.data.redis.timeout", redisTimeout, "app.bid.lock.breaker.slow-call", slowCall);
    }

    private void runScenario(ServerHandle a, ServerHandle b, Proxy proxy, GenericContainer<?> redis) throws Exception {
        try (MultiServerClient client = new MultiServerClient()) {
            // ── 준비(측정 밖) ──
            Auction auction = createAuction(a);
            List<String> tokens = createBidders(a);
            AtomicLong latest = new AtomicLong(START_PRICE);
            for (ServerHandle server : List.of(a, b)) {
                client.subscribe(server, auction.getPublicId(), p -> latest.accumulateAndGet(p, Math::max));
            }
            Thread.sleep(1000); // 구독 등록 시간

            // ── 부하 + 타이머 ──
            long phaseNanos = TimeUnit.SECONDS.toNanos(phaseSeconds);
            ConcurrentLinkedQueue<Sample> samples = new ConcurrentLinkedQueue<>();
            Snapshot[] snaps = new Snapshot[4]; // 0 = 시작, 1 = 장애 직전, 2 = 복구 직전, 3 = 끝
            long t0 = System.nanoTime();
            long deadline = t0 + 3 * phaseNanos;
            snaps[0] = snapshot(a, b);

            ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
            Future<?> faultOn = timer.schedule(() -> {
                snaps[1] = snapshot(a, b);
                injectFault(proxy);
            }, phaseNanos, TimeUnit.NANOSECONDS);
            Future<?> faultOff = timer.schedule(() -> {
                snaps[2] = snapshot(a, b);
                removeFault(proxy);
            }, 2 * phaseNanos, TimeUnit.NANOSECONDS);

            ExecutorService pool = Executors.newFixedThreadPool(bidders);
            List<Future<?>> workers = new ArrayList<>();
            try {
                for (int i = 0; i < bidders; i++) {
                    ServerHandle target = i % 2 == 0 ? a : b;
                    String token = tokens.get(i);
                    workers.add(pool.submit(() -> {
                        bidLoop(client, target, auction.getPublicId(), token, latest, t0, phaseNanos, deadline, samples);
                        return null;
                    }));
                }
                pool.shutdown();
                assertThat(pool.awaitTermination(3L * phaseSeconds + 60L, TimeUnit.SECONDS)).as("입찰 스레드 종료").isTrue();
                for (Future<?> w : workers) {
                    try {
                        w.get();
                    } catch (ExecutionException e) {
                        fail("입찰 작업 스레드에서 예외 발생: " + e.getCause(), e.getCause());
                    }
                }
                faultOn.get(5, TimeUnit.SECONDS); // 타이머 작업의 예외(프록시 제어 실패)를 여기서 드러낸다
                faultOff.get(5, TimeUnit.SECONDS);
            } finally {
                pool.shutdownNow();
                timer.shutdownNow();
                quietly(() -> removeFault(proxy)); // 중간에 실패해도 장애를 남기지 않는다(이 정리 실패가 본문 실패를 가리지 않게)
            }
            snaps[3] = snapshot(a, b);

            // ── 구간별 집계 ──
            List<Sample> all = new ArrayList<>(samples);
            int[] created = new int[3];
            int[] unexpected = new int[3];
            int[] http500 = new int[3];
            report3(all, snaps, created, unexpected, http500);

            // ── 정합성 ──
            Auction reloaded = a.bean(AuctionRepository.class).findByPublicId(auction.getPublicId()).orElseThrow();
            long bidCount = reloaded.getBidCount();
            long dbPrice = reloaded.getCurrentPrice();
            int createdTotal = created[0] + created[1] + created[2];
            String redisPrice = redisPrice(redis, reloaded.getId());
            GuardStats recoveryGuard = snaps[3].guard().minus(snaps[2].guard());
            boolean strictEquality = recoveryGuard.recordFailures() == 0 && created[2] > 0;
            line("");
            line("━━ 정합성 ━━");
            line(String.format("DB 입찰 수 %d / 201 응답 합 %d / DB 현재가 %,d / Redis 사본 가격 %s",
                    bidCount, createdTotal, dbPrice, redisPrice == null ? "(키 없음)" : redisPrice));
            line(String.format("record 실패(구간별 정상/장애/복구) %d / %d / %d  → Redis==DB 단정 %s",
                    snaps[1].guard().minus(snaps[0].guard()).recordFailures(),
                    snaps[2].guard().minus(snaps[1].guard()).recordFailures(), recoveryGuard.recordFailures(),
                    strictEquality ? "적용(복구 구간 record 실패 0, 201 있음)" : "생략(복구 구간 record 실패가 있거나 201이 없음) — Redis<=DB만 단정"));

            int total500 = http500[0] + http500[1] + http500[2];
            int totalUnexpected = unexpected[0] + unexpected[1] + unexpected[2];
            assertThat(total500).as("500 응답 수 " + http500[0] + "/" + http500[1] + "/" + http500[2]).isZero();
            assertThat(totalUnexpected).as("500·IO 등 예상 밖 응답").isZero();
            assertThat(bidCount).as("DB 입찰 수 == 201 응답 수").isEqualTo(createdTotal);
            if (redisPrice != null) {
                assertThat(Long.parseLong(redisPrice)).as("Redis 사본 가격 <= DB 현재가 (높으면 유효 입찰을 잘못 거절)").isLessThanOrEqualTo(dbPrice);
            }
            if (strictEquality) {
                assertThat(redisPrice).as("복구 후 Redis == DB").isEqualTo(String.valueOf(dbPrice));
            }
            line("정합성 OK");
        }
    }

    // ── 입찰 루프 ──────────────────────────────────────────────────────────

    /** MultiServerLoadTest의 send 모드와 같다: 생각 시간 → 보내기 직전에 현재가를 읽고 → 현재가 + 인상폭 × (1~3). */
    private void bidLoop(MultiServerClient client, ServerHandle target, String auctionId, String token, AtomicLong latest,
                         long t0, long phaseNanos, long deadline, ConcurrentLinkedQueue<Sample> samples)
            throws InterruptedException {
        while (System.nanoTime() < deadline) {
            Thread.sleep(ThreadLocalRandom.current().nextInt(thinkMillis / 2, thinkMillis * 2));
            if (System.nanoTime() >= deadline) {
                break;
            }
            long amount = latest.get() + INCREMENT * (1 + ThreadLocalRandom.current().nextInt(3));
            long start = System.nanoTime();
            int phase = (int) Math.min(2, (start - t0) / phaseNanos); // 보낸 시각의 구간
            BidResult r = client.bid(target, auctionId, token, amount);
            samples.add(new Sample(phase, r.status(), r.code(), (System.nanoTime() - start) / 1_000));
            if (r.status() == 201) {
                latest.accumulateAndGet(amount, Math::max);
            }
        }
    }

    // ── 장애 주입 ──────────────────────────────────────────────────────────

    private void injectFault(Proxy proxy) {
        try {
            if ("latency".equals(fault)) {
                proxy.toxics().latency("fault", ToxicDirection.DOWNSTREAM, latencyMs);
            } else {
                proxy.toxics().timeout("fault", ToxicDirection.DOWNSTREAM, 0); // 0 = 연결은 유지하고 응답을 안 줌
            }
        } catch (Exception e) {
            throw new IllegalStateException("장애 주입 실패", e);
        }
    }

    private void removeFault(Proxy proxy) {
        try {
            for (Toxic toxic : proxy.toxics().getAll()) {
                toxic.remove();
            }
        } catch (Exception e) {
            throw new IllegalStateException("장애 해제 실패", e);
        }
    }

    // ── 집계·리포트 ─────────────────────────────────────────────────────────

    private void report3(List<Sample> all, Snapshot[] snaps, int[] created, int[] unexpected, int[] http500) {
        line("");
        line("━━ 구간별 결과 (응답은 보낸 시각 기준, 카운터는 경계 스냅샷 차이) ━━");
        line(String.format("%-4s %6s | %5s %5s %5s %5s %5s | %8s %8s %8s | 분산락 잡음/대기초과/폴백/건너뜀/풀기실패 | 메모리락 대기초과 | 사전거절 통과/TooLow/Redis실패/record실패",
                "구간", "요청", "201", "400", "409", "500", "IO", "p50(ms)", "p95(ms)", "max(ms)"));
        for (int p = 0; p < 3; p++) {
            final int phase = p;
            List<Sample> mine = all.stream().filter(s -> s.phase() == phase).toList();
            Map<String, Integer> byStatus = new TreeMap<>();
            for (Sample s : mine) {
                byStatus.merge(s.status() + ":" + (s.code() == null ? "-" : s.code()), 1, Integer::sum);
            }
            int c201 = (int) mine.stream().filter(s -> s.status() == 201).count();
            int c400 = (int) mine.stream().filter(s -> s.status() == 400).count();
            int c409 = (int) mine.stream().filter(s -> s.status() == 409).count();
            int c500 = (int) mine.stream().filter(s -> s.status() == 500).count();
            int cIo = (int) mine.stream().filter(s -> s.status() == -1).count();
            created[p] = c201;
            http500[p] = c500;
            // 예상: 201 / 400 BID_TOO_LOW / 409 ALREADY_BIDDING. 그 밖(500, IO 오류, 다른 코드)은 모두 예상 밖.
            unexpected[p] = (int) mine.stream().filter(s -> !(s.status() == 201
                    || s.status() == 400 && "BID_TOO_LOW".equals(s.code())
                    || s.status() == 409 && "ALREADY_BIDDING".equals(s.code()))).count();
            List<Long> sorted = mine.stream().map(Sample::micros).sorted().toList();
            LockStats l0 = snaps[p].lock();
            LockStats l1 = snaps[p + 1].lock();
            GuardStats g = snaps[p + 1].guard().minus(snaps[p].guard());
            line(String.format("%-4s %,6d | %5d %5d %5d %5d %5d | %8.1f %8.1f %8.1f | %,d / %,d / %,d / %,d / %,d | %,d | %,d / %,d / %,d / %,d",
                    PHASE_NAMES[p], mine.size(), c201, c400, c409, c500, cIo,
                    percentile(sorted, 50) / 1000.0, percentile(sorted, 95) / 1000.0,
                    sorted.isEmpty() ? 0.0 : sorted.get(sorted.size() - 1) / 1000.0,
                    l1.acquired() - l0.acquired(), l1.waitTimeouts() - l0.waitTimeouts(), l1.fallbacks() - l0.fallbacks(),
                    l1.breakerSkips() - l0.breakerSkips(), l1.releaseFailures() - l0.releaseFailures(),
                    snaps[p + 1].memoryLockTimeouts() - snaps[p].memoryLockTimeouts(),
                    g.precheckPass(), g.precheckTooLow(), g.precheckFailures(), g.recordFailures()));
            line("     응답 분포 " + byStatus);
        }
        line("  메모리 락 대기 초과 = InMemoryBidLock 대기 상한(2s)에 걸린 409. 분산 락 대기 초과 = Redis 락 대기 상한에 걸린 409.");

        // 관찰 판정(단정 아님)
        LockStats f0 = snaps[1].lock();
        LockStats f1 = snaps[2].lock();
        LockStats r0 = snaps[2].lock();
        LockStats r1 = snaps[3].lock();
        double faultMaxMs = all.stream().filter(s -> s.phase() == 1).mapToLong(Sample::micros).max().orElse(0) / 1000.0;
        long faultSkips = f1.breakerSkips() - f0.breakerSkips();
        long recoveryAcquired = r1.acquired() - r0.acquired();
        long total500 = java.util.Arrays.stream(http500).sum();
        line("");
        line("━━ 관찰 판정 (단정 아님) ━━");
        line(verdict(total500 == 0) + " 500 = 0 (실제 " + total500 + ")");
        line(verdict(faultSkips > 0) + " 장애 구간 breakerSkips > 0 (실제 " + faultSkips + ")");
        line(verdict(faultMaxMs < MAX_LATENCY_VERDICT_MS) + String.format(" 장애 구간 응답 max < %.1fs (실제 %.1fms)", MAX_LATENCY_VERDICT_MS / 1000.0, faultMaxMs));
        line(verdict(recoveryAcquired > 0) + " 복구 구간에 분산 락 잡음 재개 (실제 " + recoveryAcquired + ")");
    }

    private static String verdict(boolean ok) {
        return ok ? "[충족]" : "[미충족]";
    }

    private static long percentile(List<Long> sorted, int p) {
        if (sorted.isEmpty()) {
            return 0;
        }
        int index = (int) Math.ceil(p / 100.0 * sorted.size()) - 1;
        return sorted.get(Math.max(0, Math.min(index, sorted.size() - 1)));
    }

    private Snapshot snapshot(ServerHandle a, ServerHandle b) {
        LockStats x = lockStats(a);
        LockStats y = lockStats(b);
        LockStats lock = new LockStats(x.acquired() + y.acquired(), x.waitTimeouts() + y.waitTimeouts(),
                x.fallbacks() + y.fallbacks(), x.breakerSkips() + y.breakerSkips(), x.releaseFailures() + y.releaseFailures());
        GuardStats g1 = guardStats(a);
        GuardStats g2 = guardStats(b);
        GuardStats guard = new GuardStats(g1.precheckPass() + g2.precheckPass(), g1.precheckTooLow() + g2.precheckTooLow(),
                g1.precheckSelfBid() + g2.precheckSelfBid(), g1.precheckFailures() + g2.precheckFailures(),
                g1.recordFailures() + g2.recordFailures(), g1.evictFailures() + g2.evictFailures());
        return new Snapshot(lock, a.bean(InMemoryBidLock.class).waitTimeouts() + b.bean(InMemoryBidLock.class).waitTimeouts(), guard);
    }

    private static LockStats lockStats(ServerHandle server) {
        return server.bean(BidLock.class) instanceof DistributedBidLock d ? d.stats() : new LockStats(0, 0, 0, 0, 0);
    }

    private static GuardStats guardStats(ServerHandle server) {
        return server.bean(BidPriceGuard.class) instanceof RedisBidPriceGuard redis
                ? redis.stats() : new GuardStats(0, 0, 0, 0, 0, 0);
    }

    /** 프록시를 거치지 않고(컨테이너 안 redis-cli) Redis 사본 가격을 읽는다. 키가 없으면 null. */
    private static String redisPrice(GenericContainer<?> redis, Long auctionId) throws Exception {
        String out = redis.execInContainer("redis-cli", "HGET", BidRedisKeys.bid(auctionId), BidRedisKeys.PRICE)
                .getStdout().trim();
        return out.isEmpty() ? null : out;
    }

    // ── 준비 (MultiServerLoadTest와 같은 방식) ───────────────────────────────

    private Auction createAuction(ServerHandle a) {
        User seller = a.bean(UserRepository.class).save(user("fault-seller", 9400, 0));
        LocalDateTime now = LocalDateTime.now();
        return a.bean(AuctionRepository.class).save(Auction.builder()
                .publicId(PublicIdGenerator.newUlid())
                .sellerUserId(seller.getId())
                .title("서버 2대 장애 주입").description("multi-server fault load test")
                .category(AuctionCategory.ETC).itemCondition(AuctionItemCondition.USED)
                .startPrice(START_PRICE).buyNowPrice(null)
                .startAt(now.minusMinutes(1)).endAt(now.plusMinutes(30))
                .build());
    }

    private List<String> createBidders(ServerHandle a) {
        UserRepository users = a.bean(UserRepository.class);
        JwtProvider jwt = a.bean(JwtProvider.class);
        List<String> tokens = new ArrayList<>();
        for (int i = 1; i <= bidders; i++) {
            User bidder = users.save(user("fault-b" + i, 9400, i));
            tokens.add(jwt.createAccessToken(bidder.getPublicId(), false));
        }
        return tokens;
    }

    private static User user(String emailPrefix, int phoneCode, int index) {
        return User.builder()
                .publicId(PublicIdGenerator.newUlid())
                .email(emailPrefix + "@ms.test")
                .nickname("유저" + index)
                .phone(String.format("010-%04d-%04d", phoneCode, index))
                .isAdmin(false).status(UserStatus.ACTIVE).marketingOptIn(false)
                .build();
    }

    private void line(String text) {
        report.append(text).append('\n');
    }

    private void writeReport() throws java.io.IOException {
        String text = report.toString();
        System.out.println(text);
        Path dir = Path.of("build", "reports", "multiserver");
        Files.createDirectories(dir);
        String stamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"));
        Path file = dir.resolve("multi-server-fault-" + fault + "-" + stamp + ".txt");
        Files.writeString(file, text);
        System.out.println("리포트 파일: " + file.toAbsolutePath());
    }
}
