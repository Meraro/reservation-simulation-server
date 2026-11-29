package com.example.reservation;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
class BatchReservationTransaction {
    enum Operation { RESERVE, CANCEL }

    enum Outcome {
        RESERVED, CANCELLED, PRODUCT_NOT_FOUND, RESERVATION_NOT_FOUND, ALREADY_RESERVED, SOLD_OUT
    }

    record Command(Operation operation, long userId) {}
    record Result(List<Outcome> outcomes, boolean stockUpdated) {}

    private final ReservationRepository repository;

    BatchReservationTransaction(ReservationRepository repository) {
        this.repository = repository;
    }

    @Transactional
    public Result execute(long productId, List<Command> commands) {
        var stock = repository.lockRemainingStock(productId);
        if (stock.isEmpty()) {
            return new Result(Collections.nCopies(commands.size(), Outcome.PRODUCT_NOT_FOUND), false);
        }

        int remaining = stock.get();
        List<Outcome> outcomes = new ArrayList<>(commands.size());
        for (Command command : commands) {
            long userId = command.userId();
            if (command.operation() == Operation.CANCEL) {
                if (repository.removeReservation(productId, userId)) {
                    remaining++;
                    outcomes.add(Outcome.CANCELLED);
                } else {
                    outcomes.add(Outcome.RESERVATION_NOT_FOUND);
                }
            } else if (remaining == 0) {
                boolean exists = repository.reservationExists(productId, userId).orElseThrow();
                outcomes.add(exists ? Outcome.ALREADY_RESERVED : Outcome.SOLD_OUT);
            } else if (repository.addReservation(productId, userId)) {
                remaining--;
                outcomes.add(Outcome.RESERVED);
            } else {
                outcomes.add(Outcome.ALREADY_RESERVED);
            }
        }
        int delta = remaining - stock.get();
        if (delta != 0) {
            repository.changeStock(productId, delta);
        }
        return new Result(outcomes, delta != 0);
    }
}
