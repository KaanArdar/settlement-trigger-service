package com.sportsbook.settlement.controller;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.sportsbook.settlement.dto.message.EventOutcomeMessage;
import com.sportsbook.settlement.exception.MessagePublishException;
import com.sportsbook.settlement.service.EventOutcomeService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(EventOutcomeController.class)
class EventOutcomeControllerTest {

    @Autowired MockMvc mvc;
    @MockitoBean EventOutcomeService service;

    private static final String VALID = """
            {"eventId":1,"eventName":"A vs B","eventWinnerId":101}""";

    @Test
    void acceptsAndPublishesValidOutcome() throws Exception {
        mvc.perform(post("/api/v1/event-outcomes").contentType(MediaType.APPLICATION_JSON).content(VALID))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.eventId").value(1))
                .andExpect(jsonPath("$.eventWinnerId").value(101));
        verify(service).publish(new EventOutcomeMessage(1L, "A vs B", 101L));
    }

    @Test
    void rejectsMissingAndBlankFieldsWithFieldErrors() throws Exception {
        mvc.perform(post("/api/v1/event-outcomes").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"eventId\":0,\"eventName\":\"x\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors.eventId").exists())
                .andExpect(jsonPath("$.errors.eventWinnerId").exists());
        verify(service, never()).publish(any());
    }

    @Test
    void rejectsNonNumericIds() throws Exception {
        mvc.perform(post("/api/v1/event-outcomes").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"eventId\":\"event-1\",\"eventName\":\"x\",\"eventWinnerId\":101}"))
                .andExpect(status().isBadRequest());
        verify(service, never()).publish(any());
    }

    @Test
    void rejectsMalformedJson() throws Exception {
        mvc.perform(post("/api/v1/event-outcomes").contentType(MediaType.APPLICATION_JSON).content("{nope"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void returns503WhenKafkaDoesNotAcknowledge() throws Exception {
        doThrow(new MessagePublishException("down", null)).when(service).publish(any());
        mvc.perform(post("/api/v1/event-outcomes").contentType(MediaType.APPLICATION_JSON).content(VALID))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.title").value("Messaging unavailable"));
    }
}
