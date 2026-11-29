package com.example.reservation;

import java.util.function.BiConsumer;
import org.springframework.http.HttpStatus;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

@Service
public class ReservationService {
    private final ReservationRepository repository;
    enum Strategy { PESSIMISTIC, CONDITIONAL }
    enum CancellationStrategy { LOCK_FIRST, UPDATE_FIRST }
    private final Strategy strategy;
    private final CancellationStrategy cancellationStrategy;

    ReservationService(ReservationRepository repository, @Value("${reservation.strategy}") Strategy strategy,
            @Value("${reservation.cancellation-strategy}") CancellationStrategy cancellationStrategy) {
        this.repository = repository;
        this.strategy = strategy;
        this.cancellationStrategy = cancellationStrategy;
    }

    public Product createProduct(String name, int stock) {
        return repository.createProduct(name.strip(), stock);
    }

    public Product getProduct(long productId) {
        return repository.findProduct(productId).orElseThrow(ReservationService::productNotFound);
    }

    Product getProduct(long productId, BiConsumer<Double, Double> timings) {
        return repository.findProduct(productId, timings).orElseThrow(ReservationService::productNotFound);
    }

    public Reservation getReservation(long productId, long userId) {
        if (!hasReservation(productId, userId)) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Reservation not found");
        }
        return new Reservation(productId, userId);
    }

    @Transactional
    public void reserve(long productId, long userId) {
        boolean acquired = switch (strategy) {
            case PESSIMISTIC -> takeSeatWithLock(productId);
            case CONDITIONAL -> repository.takeSeatIfAvailable(productId);
        };
        if (!acquired) {
            if (hasReservation(productId, userId)) {
                throw alreadyReserved();
            }
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Sold out");
        }
        if (!repository.addReservation(productId, userId)) {
            throw alreadyReserved();
        }
    }

    private boolean takeSeatWithLock(long productId) {
        if (lockProduct(productId) == 0) {
            return false;
        }
        repository.changeStock(productId, -1);
        return true;
    }

    private boolean hasReservation(long productId, long userId) {
        return repository.reservationExists(productId, userId).orElseThrow(ReservationService::productNotFound);
    }

    private static ResponseStatusException alreadyReserved() {
        return new ResponseStatusException(HttpStatus.CONFLICT, "Already reserved");
    }

    @Transactional
    public void cancel(long productId, long userId) {
        switch (cancellationStrategy) {
            case LOCK_FIRST -> cancelWithLock(productId, userId);
            case UPDATE_FIRST -> cancelWithUpdate(productId, userId);
        }
    }

    private void cancelWithLock(long productId, long userId) {
        lockProduct(productId);
        deleteReservation(productId, userId);
        repository.changeStock(productId, 1);
    }

    private void cancelWithUpdate(long productId, long userId) {
        if (!repository.restoreSeatIfBelowInitialStock(productId)) {
            getProduct(productId);
            throw reservationNotFound();
        }
        deleteReservation(productId, userId);
    }

    private void deleteReservation(long productId, long userId) {
        if (!repository.removeReservation(productId, userId)) {
            throw reservationNotFound();
        }
    }

    private static ResponseStatusException reservationNotFound() {
        return new ResponseStatusException(HttpStatus.NOT_FOUND, "Reservation not found");
    }

    private int lockProduct(long productId) {
        return repository.lockRemainingStock(productId).orElseThrow(ReservationService::productNotFound);
    }

    private static ResponseStatusException productNotFound() {
        return new ResponseStatusException(HttpStatus.NOT_FOUND, "Product not found");
    }
}
