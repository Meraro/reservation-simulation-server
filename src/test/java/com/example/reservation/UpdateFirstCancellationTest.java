package com.example.reservation;

import org.springframework.test.context.TestPropertySource;

@TestPropertySource(properties = {
        "reservation.strategy=PESSIMISTIC",
        "reservation.cancellation-strategy=UPDATE_FIRST"
})
class UpdateFirstCancellationTest extends ReservationIntegrationTest {}
