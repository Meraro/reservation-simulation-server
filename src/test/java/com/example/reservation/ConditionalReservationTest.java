package com.example.reservation;

import org.springframework.test.context.TestPropertySource;

@TestPropertySource(properties = "reservation.strategy=CONDITIONAL")
class ConditionalReservationTest extends ReservationIntegrationTest {}
