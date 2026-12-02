package com.sportsbook.settlement.dto.request;

import com.sportsbook.settlement.dto.message.EventOutcomeMessage;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

public record EventOutcomeRequest(
        @NotNull @Positive Long eventId,
        @NotBlank String eventName,
        @NotNull @Positive Long eventWinnerId) {

    public EventOutcomeMessage toMessage() {
        return new EventOutcomeMessage(eventId, eventName.strip(), eventWinnerId);
    }

}
