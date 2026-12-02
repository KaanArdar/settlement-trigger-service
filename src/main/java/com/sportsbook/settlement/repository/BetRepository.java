package com.sportsbook.settlement.repository;

import com.sportsbook.settlement.model.Bet;
import com.sportsbook.settlement.model.BetStatus;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Slice;
import org.springframework.data.jpa.repository.JpaRepository;

public interface BetRepository extends JpaRepository<Bet, Long> {

    Slice<Bet> findByEventIdAndStatusAndIdGreaterThanOrderById(Long eventId, BetStatus status, Long afterId, Pageable page);

}
