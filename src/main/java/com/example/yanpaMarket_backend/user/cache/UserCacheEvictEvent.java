package com.example.yanpaMarket_backend.user.cache;

/**
 * [무엇] "이 사용자의 요약 캐시(userSummaryByPublicId)를 모든 서버에서 지워라"는 요청.
 *
 * [누가 발행하나] 닉네임·상태(탈퇴/정지)처럼 UserSummary에 담긴 값을 바꾸는 서비스가 트랜잭션 안에서
 *   ApplicationEventPublisher.publishEvent(new UserCacheEvictEvent(publicId))로 발행한다.
 *   실제 삭제는 UserSummaryCacheInvalidator가 커밋 후(AFTER_COMMIT)에 한다.
 *
 * @param publicId 캐시 키와 같은 사용자 publicId(JWT subject)
 */
public record UserCacheEvictEvent(String publicId) {
}
