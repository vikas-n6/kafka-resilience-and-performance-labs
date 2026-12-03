package com.paymentlab;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling // Module 4: backpressure control loop + (later) reconciliation workers
public class PaymentLabApplication {

    public static void main(String[] args) {
        SpringApplication.run(PaymentLabApplication.class, args);
    }
}
