package com.sportsbook.settlement.dto.message;

public record BetSettlementMessage(Long betId, Long eventId, Long actualWinnerId) {
}
