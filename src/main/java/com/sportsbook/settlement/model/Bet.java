package com.sportsbook.settlement.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.math.BigDecimal;
import java.time.Instant;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;

@Entity
@Table(name = "bets", indexes = @Index(columnList = "eventId,status"))
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class Bet {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false)
    private Long userId;

    @Column(nullable = false)
    private Long eventId;

    @Column(nullable = false)
    private Long eventMarketId;

    @Column(nullable = false)
    private Long eventWinnerId;

    @Column(nullable = false, precision = 19, scale = 2)
    private BigDecimal betAmount;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private BetStatus status = BetStatus.PENDING;

    private Instant settledAt;

    @Version
    private long version;

    public Bet(Long userId, Long eventId, Long eventMarketId, Long eventWinnerId, BigDecimal betAmount) {
        this.userId = userId;
        this.eventId = eventId;
        this.eventMarketId = eventMarketId;
        this.eventWinnerId = eventWinnerId;
        this.betAmount = betAmount;
    }

    public boolean settle(Long actualWinnerId, Instant settledAt) {
        if (status != BetStatus.PENDING) {
            return false;
        }
        this.status = eventWinnerId.equals(actualWinnerId) ? BetStatus.WON : BetStatus.LOST;
        this.settledAt = settledAt;
        return true;
    }
}
