package com.example.orchestrator.jobs;

import lombok.extern.slf4j.Slf4j;
import org.quartz.Job;
import org.quartz.JobDataMap;
import org.quartz.JobExecutionContext;
import org.quartz.JobExecutionException;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.mail.MailException;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;

/**
 * EmailNotificationJob – sends an email notification on demand.
 *
 * <h2>Spring DI in Quartz Jobs</h2>
 * <p>Because {@link com.example.orchestrator.config.AutoWiringSpringBeanJobFactory}
 * calls {@code beanFactory.autowireBean(job)} on every newly created job instance,
 * standard Spring annotations like {@code @Autowired} work inside job classes.
 *
 * <p>Here {@link JavaMailSender} is injected with {@code required = false}.
 * This allows the application to start even if no mail server is configured
 * (e.g. in development / unit-test environments), providing a graceful fallback
 * instead of a hard startup failure.
 *
 * <h2>Durable / On-demand (Command Pattern)</h2>
 * <p>This job is registered without any trigger (see
 * {@link com.example.orchestrator.config.SchedulerStartupRunner#registerEmailJob()}).
 * It only executes when explicitly triggered via:
 * <pre>
 *   scheduler.triggerJob(JobKey.jobKey("emailJob", "notifications"), jobData);
 * </pre>
 * or through the REST API {@code POST /api/scheduler/jobs/notifications/emailJob/trigger}.
 *
 * <p>This "command pattern" is ideal for event-driven notifications where another
 * part of the system (e.g. a business event, an alert, another job completing)
 * decides when to send an email.
 */
@Slf4j
public class EmailNotificationJob implements Job {

    /**
     * required=false: if no mail server is configured, Spring injects null
     * instead of failing the application startup with a NoSuchBeanDefinitionException.
     */
    @Autowired(required = false)
    private JavaMailSender mailSender;

    @Override
    public void execute(JobExecutionContext context) throws JobExecutionException {
        JobDataMap data = context.getMergedJobDataMap();

        String to      = data.getString("to");
        String subject = data.getString("subject");
        String body    = data.getString("body");

        log.info("EmailNotificationJob started: to={}, subject={}", to, subject);

        if (mailSender == null) {
            log.warn("JavaMailSender not configured – skipping email send. to={}", to);
            return;
        }

        try {
            SimpleMailMessage message = new SimpleMailMessage();
            message.setTo(to);
            message.setSubject(subject);
            message.setText(body);
            message.setFrom("noreply@example.com");

            mailSender.send(message);
            log.info("Email sent successfully to: {}", to);

        } catch (MailException e) {
            log.error("Failed to send email to {}: {}", to, e.getMessage());
            throw new JobExecutionException("Email send failed", e);
        }
    }
}
