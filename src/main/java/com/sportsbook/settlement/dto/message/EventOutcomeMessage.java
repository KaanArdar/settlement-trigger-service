package com.sportsbook.settlement.dto.message;

public record EventOutcomeMessage(Long eventId, String eventName, Long eventWinnerId) {
}
