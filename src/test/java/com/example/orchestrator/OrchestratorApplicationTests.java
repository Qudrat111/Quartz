package com.example.orchestrator;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

/**
 * OrchestratorApplicationTests – verifies that the Spring application context
 * loads successfully.
 *
 * <p>Uses an in-memory H2 database and disables Quartz's JDBC job store so
 * tests can run without a real PostgreSQL instance.  Flyway is also disabled
 * to avoid running migrations against H2.
 *
 * <p>This "smoke test" catches:
 * <ul>
 *   <li>Missing beans / circular dependencies</li>
 *   <li>Invalid configuration properties</li>
 *   <li>Classpath issues</li>
 * </ul>
 */
@SpringBootTest
class OrchestratorApplicationTests {

    @Test
    void contextLoads() {
        // If the Spring context starts up without exceptions, this test passes.
        // This validates the entire wiring: beans, configuration, listeners,
        // services, and controller auto-configuration.
    }
}
