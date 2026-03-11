package com.example.orchestrator.config;

import org.quartz.spi.TriggerFiredBundle;
import org.springframework.beans.factory.config.AutowireCapableBeanFactory;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationContextAware;
import org.springframework.scheduling.quartz.SpringBeanJobFactory;

/**
 * AutoWiringSpringBeanJobFactory – bridges Quartz's job instantiation with
 * Spring's dependency injection container.
 *
 * <h2>Why this class is needed</h2>
 * <p>Quartz creates {@link org.quartz.Job} instances itself, completely outside
 * Spring's application context.  This means that any {@code @Autowired} fields
 * in a Job class would <em>not</em> be injected by default.
 *
 * <p>By overriding {@link #createJobInstance(TriggerFiredBundle)} we obtain a
 * reference to Spring's {@link AutowireCapableBeanFactory} and call
 * {@link AutowireCapableBeanFactory#autowireBean(Object)} on every newly created
 * job object.  This retroactively injects all Spring-managed dependencies
 * ({@code @Autowired}, {@code @Value}, {@code @Resource}, etc.) into the job
 * instance before Quartz calls its {@code execute()} method.
 *
 * <h2>Quartz concept illustrated</h2>
 * <p>Quartz's {@link org.quartz.spi.JobFactory} SPI allows you to plug in any
 * object-creation strategy.  {@link SpringBeanJobFactory} is the Spring
 * integration base class; this subclass adds full autowiring support.
 */
public class AutoWiringSpringBeanJobFactory extends SpringBeanJobFactory
        implements ApplicationContextAware {

    private AutowireCapableBeanFactory beanFactory;

    /**
     * Called by Spring when the application context is available.
     * We store the {@link AutowireCapableBeanFactory} so it can be used
     * during job creation at runtime.
     */
    @Override
    public void setApplicationContext(ApplicationContext applicationContext) {
        this.beanFactory = applicationContext.getAutowireCapableBeanFactory();
    }

    /**
     * Creates a Quartz Job instance and then wires its Spring dependencies.
     *
     * <p>Quartz calls this method each time a trigger fires (for stateless jobs)
     * or each time a new execution begins.  The superclass handles the actual
     * instantiation; we simply autowire the result before returning it.
     *
     * @param bundle contains the JobDetail and Trigger that caused this execution
     * @return a fully Spring-autowired Job instance
     */
    @Override
    protected Object createJobInstance(TriggerFiredBundle bundle) throws Exception {
        Object job = super.createJobInstance(bundle);
        // Inject @Autowired, @Value, @Resource, and @PostConstruct into the job
        beanFactory.autowireBean(job);
        return job;
    }
}
