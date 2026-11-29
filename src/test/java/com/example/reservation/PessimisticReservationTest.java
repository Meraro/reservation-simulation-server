package com.example.reservation;

import org.springframework.test.context.TestPropertySource;

@TestPropertySource(properties = "reservation.strategy=PESSIMISTIC")
class PessimisticReservationTest extends ReservationIntegrationTest {}
