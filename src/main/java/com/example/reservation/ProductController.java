package com.example.reservation;

import com.example.reservation.BatchReservationTransaction.Command;
import com.example.reservation.BatchReservationTransaction.Operation;
import jakarta.servlet.http.HttpServletRequest;
import java.net.URI;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.PositiveOrZero;
import jakarta.validation.constraints.Size;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.context.request.async.DeferredResult;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/products")
class ProductController {
    private final ReservationService service;
    private final ProductReservationBatcher batcher;
    private final ExperimentTelemetry telemetry;

    ProductController(ReservationService service, ObjectProvider<ProductReservationBatcher> batcher,
            ObjectProvider<ExperimentTelemetry> telemetry) {
        this.service = service;
        this.batcher = batcher.getIfAvailable();
        this.telemetry = telemetry.getIfAvailable();
    }

    record CreateProduct(@NotBlank @Size(max = 100) String name,
                         @NotNull @PositiveOrZero Integer stock) {}

    record Reserve(@NotNull @Positive Long userId) {}

    @PostMapping
    ResponseEntity<Product> create(@Valid @RequestBody CreateProduct request) {
        Product product = service.createProduct(request.name(), request.stock());
        return ResponseEntity.created(URI.create("/products/" + product.id())).body(product);
    }

    @GetMapping("/{productId}")
    Product get(@PathVariable @Positive long productId, HttpServletRequest request) {
        if (telemetry != null && telemetry.timesProductRead(request)) {
            return service.getProduct(productId,
                    (acquire, sql) -> telemetry.recordProductRead(request, productId, acquire, sql));
        }
        return service.getProduct(productId);
    }

    @PostMapping("/{productId}/reservations")
    Object reserve(@PathVariable @Positive long productId, @Valid @RequestBody Reserve request) {
        if (batcher != null) {
            return submit(productId, new Command(Operation.RESERVE, request.userId()));
        }
        service.reserve(productId, request.userId());
        return reserved(productId, request.userId());
    }

    @GetMapping("/{productId}/reservations/{userId}")
    Reservation getReservation(@PathVariable @Positive long productId, @PathVariable @Positive long userId) {
        return service.getReservation(productId, userId);
    }

    @DeleteMapping("/{productId}/reservations/{userId}")
    Object cancel(@PathVariable @Positive long productId, @PathVariable @Positive long userId) {
        if (batcher != null) {
            return submit(productId, new Command(Operation.CANCEL, userId));
        }
        service.cancel(productId, userId);
        return ResponseEntity.noContent().build();
    }

    private DeferredResult<ResponseEntity<Void>> submit(long productId, Command command) {
        var response = new DeferredResult<ResponseEntity<Void>>();
        batcher.submit(productId, command).whenComplete((outcome, failure) -> {
            if (failure != null) {
                response.setErrorResult(failure);
                return;
            }
            switch (outcome) {
                case RESERVED -> response.setResult(reserved(productId, command.userId()));
                case CANCELLED -> response.setResult(ResponseEntity.noContent().build());
                case PRODUCT_NOT_FOUND -> response.setErrorResult(
                        new ResponseStatusException(HttpStatus.NOT_FOUND, "Product not found"));
                case RESERVATION_NOT_FOUND -> response.setErrorResult(
                        new ResponseStatusException(HttpStatus.NOT_FOUND, "Reservation not found"));
                case ALREADY_RESERVED -> response.setErrorResult(
                        new ResponseStatusException(HttpStatus.CONFLICT, "Already reserved"));
                case SOLD_OUT -> response.setErrorResult(
                        new ResponseStatusException(HttpStatus.CONFLICT, "Sold out"));
            }
        });
        return response;
    }

    private static ResponseEntity<Void> reserved(long productId, long userId) {
        return ResponseEntity.created(URI.create("/products/" + productId + "/reservations/" + userId)).build();
    }
}
