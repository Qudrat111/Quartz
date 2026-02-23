package com.example.orchestrator.calendar;

import lombok.extern.slf4j.Slf4j;
import org.quartz.impl.calendar.HolidayCalendar;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.Calendar;
import java.util.TimeZone;

/**
 * BusinessCalendarConfig – Spring configuration for Quartz Calendar objects.
 *
 * <h2>Quartz Calendars explained</h2>
 * <p>A Quartz {@link org.quartz.Calendar} is a named object that defines a set
 * of times to <em>exclude</em> from a trigger's schedule.  Unlike a trigger's
 * cron expression (which defines when to fire), a calendar defines when
 * <em>NOT</em> to fire.
 *
 * <p>Calendar types available in Quartz:
 * <ul>
 *   <li>{@link org.quartz.impl.calendar.HolidayCalendar} – excludes specific dates</li>
 *   <li>{@link org.quartz.impl.calendar.CronCalendar} – excludes times matching a cron expression</li>
 *   <li>{@link org.quartz.impl.calendar.DailyCalendar} – excludes a daily time range</li>
 *   <li>{@link org.quartz.impl.calendar.WeeklyCalendar} – excludes specific days of the week</li>
 *   <li>{@link org.quartz.impl.calendar.MonthlyCalendar} – excludes specific days of the month</li>
 *   <li>{@link org.quartz.impl.calendar.AnnualCalendar} – excludes specific days per year</li>
 * </ul>
 *
 * <p>Calendars can be chained (a calendar can have a base calendar), allowing
 * you to compose rules: e.g. "exclude weekends AND holidays".
 *
 * <p>Calendars are serialised into {@code QRTZ_CALENDARS} and are referenced
 * by triggers via {@link org.quartz.TriggerBuilder#modifiedByCalendar(String)}.
 */
@Slf4j
@Configuration
public class BusinessCalendarConfig {

    /**
     * Returns the primary business holiday calendar used by the Cleanup job's trigger.
     *
     * <p>Exposed as a named Spring bean so it can be injected into both
     * {@link com.example.orchestrator.config.QuartzConfig} (for the SchedulerFactoryBean)
     * and {@link com.example.orchestrator.config.SchedulerStartupRunner} (for calendar
     * registration).
     */
    @Bean
    public HolidayCalendar businessHolidayCalendar() {
        HolidayCalendar calendar = new HolidayCalendar();
        calendar.setTimeZone(TimeZone.getTimeZone("America/New_York"));

        Calendar cal = Calendar.getInstance(TimeZone.getTimeZone("America/New_York"));
        int year = cal.get(Calendar.YEAR);

        // New Year's Day
        addHoliday(calendar, year, Calendar.JANUARY, 1);
        // Independence Day
        addHoliday(calendar, year, Calendar.JULY, 4);
        // Thanksgiving (approximate – 4th Thursday of November)
        addHoliday(calendar, year, Calendar.NOVEMBER, 28);
        // Christmas Day
        addHoliday(calendar, year, Calendar.DECEMBER, 25);

        log.info("BusinessCalendarConfig: registered {} holiday exclusions for year {}",
                4, year);
        return calendar;
    }

    private void addHoliday(HolidayCalendar calendar, int year, int month, int day) {
        Calendar date = Calendar.getInstance();
        date.set(year, month, day, 0, 0, 0);
        date.set(Calendar.MILLISECOND, 0);
        calendar.addExcludedDate(date.getTime());
    }
}
