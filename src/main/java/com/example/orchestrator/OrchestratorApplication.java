package com.example.orchestrator;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Entry point for the Enterprise Task Orchestrator.
 *
 * <p>Spring Boot auto-configuration will:
 * <ul>
 *   <li>Detect {@code spring-boot-starter-quartz} and create a {@link org.quartz.Scheduler}
 *       backed by the JDBC job store configured in {@code application.yml}.</li>
 *   <li>Run Flyway migrations to create/update Quartz tables before the scheduler starts.</li>
 *   <li>Invoke all {@link org.springframework.boot.CommandLineRunner} beans
 *       (e.g. {@link com.example.orchestrator.config.SchedulerStartupRunner}) after context refresh.</li>
 * </ul>
 */
@SpringBootApplication
public class OrchestratorApplication {

    public static void main(String[] args) {
        SpringApplication.run(OrchestratorApplication.class, args);
    }
}
