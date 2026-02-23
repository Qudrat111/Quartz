package com.example.orchestrator.config;

import com.example.orchestrator.listeners.GlobalJobListener;
import com.example.orchestrator.listeners.GlobalTriggerListener;
import com.example.orchestrator.listeners.SchedulerLifecycleListener;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.quartz.SchedulerFactoryBeanCustomizer;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * QuartzConfig – central Spring configuration for the Quartz Scheduler.
 *
 * <h2>Design approach: SchedulerFactoryBeanCustomizer</h2>
 * <p>Rather than replacing Spring Boot's auto-configured {@code SchedulerFactoryBean}
 * entirely (which would require duplicating all datasource/properties wiring),
 * this class uses {@link SchedulerFactoryBeanCustomizer} to apply additional
 * configuration on top of what Boot already set up.  This is the recommended
 * approach for extending the auto-configured scheduler.
 *
 * <p>Boot's auto-configuration handles:
 * <ul>
 *   <li>Datasource injection (only when {@code spring.quartz.job-store-type=jdbc})</li>
 *   <li>Quartz properties from {@code spring.quartz.properties.*}</li>
 *   <li>Schema initialisation (disabled here via {@code jdbc.initialize-schema=never})</li>
 * </ul>
 *
 * <p>This customizer adds:
 * <ul>
 *   <li>Our custom {@link AutoWiringSpringBeanJobFactory} (enables {@code @Autowired} in jobs)</li>
 *   <li>Global listeners covering all jobs and triggers</li>
 *   <li>Production-safe options (no overwrite, graceful shutdown)</li>
 * </ul>
 */
@Configuration
public class QuartzConfig {

    @Autowired
    private ApplicationContext applicationContext;

    /**
     * AutoWiringSpringBeanJobFactory – bridges Quartz's default job factory with
     * Spring's autowiring mechanism.  Without this, {@code @Autowired} fields
     * inside Job classes would be {@code null}.
     */
    @Bean
    public AutoWiringSpringBeanJobFactory springBeanJobFactory() {
        AutoWiringSpringBeanJobFactory factory = new AutoWiringSpringBeanJobFactory();
        factory.setApplicationContext(applicationContext);
        return factory;
    }

    /**
     * {@link SchedulerFactoryBeanCustomizer} – adds our customizations to the
     * Spring Boot auto-configured {@code SchedulerFactoryBean} without replacing it.
     *
     * <p>The customizer is called during Spring Boot's Quartz auto-configuration,
     * after the datasource and properties have been set, giving us a chance to
     * plug in additional components.
     *
     * <p>This approach is environment-agnostic: it works regardless of whether
     * the job store is JDBC (production) or in-memory (tests), because we do not
     * touch the datasource configuration here.
     *
     * @param jobListener        global job lifecycle observer
     * @param triggerListener    global trigger listener (supports maintenance mode)
     * @param schedulerListener  scheduler lifecycle observer
     */
    @Bean
    public SchedulerFactoryBeanCustomizer schedulerFactoryBeanCustomizer(
            GlobalJobListener jobListener,
            GlobalTriggerListener triggerListener,
            SchedulerLifecycleListener schedulerListener) {

        return factory -> {
            // Plug in the Spring-aware job factory so @Autowired works in job classes
            factory.setJobFactory(springBeanJobFactory());

            // Register global listeners – they receive events from ALL jobs/triggers,
            // including those registered dynamically at runtime
            factory.setGlobalJobListeners(jobListener);
            factory.setGlobalTriggerListeners(triggerListener);
            factory.setSchedulerListeners(schedulerListener);

            // Do NOT overwrite job details already persisted in the DB on startup.
            // This preserves accumulated state (e.g. run counters in JobDataMap).
            factory.setOverwriteExistingJobs(false);

            // Graceful shutdown: wait for running jobs to finish before the JVM exits.
            // Pairs with spring.quartz.wait-for-jobs-to-complete-on-shutdown=true in
            // application.yml (belt-and-suspenders approach).
            factory.setWaitForJobsToCompleteOnShutdown(true);
        };
    }
}
