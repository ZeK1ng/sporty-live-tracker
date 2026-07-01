package com.sporty.livetracker.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

@Configuration
public class SchedulerConfig {

    @Bean(destroyMethod = "shutdownNow")
    public ScheduledExecutorService scheduledExecutorService(
            @Value("${scheduler.thread-pool-size:10}") int poolSize) {
        return Executors.newScheduledThreadPool(poolSize);
    }
}
