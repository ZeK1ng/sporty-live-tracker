package com.sporty.livetracker;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.retry.annotation.EnableRetry;

@SpringBootApplication
@EnableRetry
public class LiveTrackerApplication {

    public static void main(String[] args) {
        SpringApplication.run(LiveTrackerApplication.class, args);
    }
}
