package com.wiggle.tests;

import com.wiggle.client.WiggleClient;
import com.wiggle.client.flow.FlowSpec;
import com.wiggle.client.worker.WorkerOptions;
import com.wiggle.core.InstanceView;
import com.wiggle.core.Json;
import com.wiggle.server.ServerConfig;
import com.wiggle.server.WiggleServer;
import com.wiggle.testfixtures.TestPorts;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** The worker a {@link WiggleClient} creates on {@code register(flowSpec, handlers)} and runs from {@code start()}. */
class ImplicitWorkerTest {

    interface Steps {
        Map<String, Object> a(Map<String, Object> ctx);
        Map<String, Object> b(Map<String, Object> ctx);
    }

    public static final class StepsH implements Steps {
        public Map<String, Object> a(Map<String, Object> c) { return put(c, "a", 1L); }
        public Map<String, Object> b(Map<String, Object> c) { return put(c, "b", (Long) c.get("a") + 1); }
    }

    interface Other {
        Map<String, Object> c(Map<String, Object> ctx);
    }

    public static final class OtherH implements Other {
        public Map<String, Object> c(Map<String, Object> c) { return put(c, "c", 3L); }
    }

    private static final FlowSpec FLOW = FlowSpec.define("implicit-a", 1, Map.class, Steps.class,
            (f, s) -> f.thenApply(s::a).thenApply(s::b));

    private static final FlowSpec OTHER = FlowSpec.define("implicit-b", 1, Map.class, Other.class,
            (f, s) -> f.thenApply(s::c));

    private static Map<String, Object> put(Map<String, Object> ctx, String k, Object v) {
        Map<String, Object> n = new LinkedHashMap<>(ctx);
        n.put(k, v);
        return n;
    }

    private static ServerConfig config() {
        return new ServerConfig(TestPorts.free(), "implicit-node", null, null, null, 4,
                Duration.ofMillis(100), Duration.ofMillis(500), 3, Duration.ofSeconds(20),
                Duration.ofMillis(500), Duration.ofHours(1), 100, 0);
    }

    private static Map<String, Object> run(WiggleClient client, FlowSpec spec) {
        InstanceView v = client.awaitCompletion(client.start(spec, Map.of()), Duration.ofSeconds(20));
        assertEquals("COMPLETED", v.status(), spec.name());
        return Json.asObject(v.context());
    }

    @Test
    @DisplayName("register(flowSpec, handlers) then start() runs every registered flow")
    void registerThenStart() throws Exception {
        try (WiggleServer server = new WiggleServer(config()).start();
             WiggleClient client = new WiggleClient(server.baseUrl())) {
            client.register(FLOW, new StepsH());
            client.register(OTHER, new OtherH());
            client.start();

            assertEquals(2L, run(client, FLOW).get("b"));
            assertEquals(3L, run(client, OTHER).get("c"));
        }
    }

    @Test
    @DisplayName("options given on register or on start both run the worker")
    void optionsOnRegisterOrStart() throws Exception {
        try (WiggleServer server = new WiggleServer(config()).start()) {
            try (WiggleClient client = new WiggleClient(server.baseUrl())) {
                client.register(FLOW, new StepsH(), WorkerOptions.defaults().withConcurrency(2));
                client.register(OTHER, new OtherH());
                client.start();
                assertEquals(2L, run(client, FLOW).get("b"));
                assertEquals(3L, run(client, OTHER).get("c"));
            }
            try (WiggleClient client = new WiggleClient(server.baseUrl())) {
                client.register(FLOW, new StepsH());
                client.register(OTHER, new OtherH());
                client.start(WorkerOptions.defaults().withConcurrency(3));
                assertEquals(2L, run(client, FLOW).get("b"));
                assertEquals(3L, run(client, OTHER).get("c"));
            }
        }
    }

    @Test
    @DisplayName("start() with nothing registered, and a handler registered after start(), both fail")
    void misuseFails() throws Exception {
        try (WiggleServer server = new WiggleServer(config()).start();
             WiggleClient client = new WiggleClient(server.baseUrl())) {
            assertThrows(IllegalStateException.class, client::start);

            client.register(FLOW, new StepsH());
            client.start();
            client.start();
            assertThrows(IllegalStateException.class, () -> client.register(OTHER, new OtherH()));
            client.register(OTHER);
            assertEquals(2L, run(client, FLOW).get("b"));
        }
    }
}
