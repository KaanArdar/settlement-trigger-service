package com.sportsbook.settlement.repository;

import com.sportsbook.settlement.model.Bet;
import com.sportsbook.settlement.model.BetStatus;
import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;

public interface BetRepository extends JpaRepository<Bet, Long> {

    List<Bet> findByEventIdAndStatusOrderById(Long eventId, BetStatus status);

}
