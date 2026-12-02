package com.sportsbook.settlement.controller;

import lombok.RequiredArgsConstructor;
import com.sportsbook.settlement.dto.message.EventOutcomeMessage;
import com.sportsbook.settlement.dto.request.EventOutcomeRequest;
import com.sportsbook.settlement.service.EventOutcomeService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/event-outcomes")
@RequiredArgsConstructor
public class EventOutcomeController {

    private final EventOutcomeService eventOutcomeService;

    @PostMapping
    @ResponseStatus(HttpStatus.ACCEPTED)
    public EventOutcomeMessage publish(@Valid @RequestBody EventOutcomeRequest request) {
        EventOutcomeMessage outcome = request.toMessage();
        eventOutcomeService.publish(outcome);
        return outcome;
    }
}
