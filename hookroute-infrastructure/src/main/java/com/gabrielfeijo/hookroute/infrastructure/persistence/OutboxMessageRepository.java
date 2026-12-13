package com.gabrielfeijo.hookroute.infrastructure.persistence;

import com.gabrielfeijo.hookroute.domain.OutboxStatus;
import jakarta.persistence.LockModeType;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.jpa.repository.QueryHints;
import org.springframework.data.repository.query.Param;
import jakarta.persistence.QueryHint;

public interface OutboxMessageRepository extends JpaRepository<OutboxMessageEntity, UUID> {
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @QueryHints(@QueryHint(name = "jakarta.persistence.lock.timeout", value = "-2"))
    @Query("select o from OutboxMessageEntity o where o.status = :status and o.availableAt <= :now order by o.createdAt")
    List<OutboxMessageEntity> lockDue(@Param("status") OutboxStatus status, @Param("now") Instant now, Pageable pageable);

    long countByStatus(OutboxStatus status);

    @Query("select min(o.createdAt) from OutboxMessageEntity o where o.status = :status")
    Optional<Instant> oldestCreatedAt(@Param("status") OutboxStatus status);
}
