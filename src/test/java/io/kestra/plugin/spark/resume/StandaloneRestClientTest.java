package io.kestra.plugin.spark.resume;

import java.io.IOException;
import java.net.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import io.kestra.core.http.client.configurations.HttpConfiguration;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.http.client.configurations.TimeoutConfiguration;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.JacksonMapper;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

@KestraTest
class StandaloneRestClientTest {
    @Inject
    private RunContextFactory runContextFactory;

    private static final ClusterSubmission SUBMISSION = new ClusterSubmission(
        "file:///opt/app.jar", "com.example.App", List.of(), Map.of(), Map.of()
    );

    @Test
    void createSendsTheSparkSubmitProtocolMessage() throws Exception {
        try (var master = new StubSparkMaster(); var client = new StandaloneRestClient(runContextFactory.of(), config(null, null), master.url() + "/")) {
            var submissionId = client.create(
                new ClusterSubmission(
                    "file:///opt/app.jar",
                    "com.example.App",
                    List.of("a", "b"),
                    Map.of("spark.app.name", "app"),
                    Map.of("SPARK_CONF", "x")
                )
            );

            assertThat(submissionId, is(StubSparkMaster.SUBMISSION_ID));
            assertThat(master.createBodies, hasSize(1));

            var body = JacksonMapper.ofJson().readTree(master.createBodies.getFirst());
            assertThat(body.get("action").asText(), is("CreateSubmissionRequest"));
            assertThat(body.get("clientSparkVersion").isNull(), is(false));
            assertThat(body.get("appResource").asText(), is("file:///opt/app.jar"));
            assertThat(body.get("mainClass").asText(), is("com.example.App"));
            assertThat(body.get("appArgs").get(1).asText(), is("b"));
            assertThat(body.get("sparkProperties").get("spark.app.name").asText(), is("app"));
            assertThat(body.get("environmentVariables").get("SPARK_CONF").asText(), is("x"));
        }
    }

    @Test
    void createFailsWhenTheMasterRejectsTheSubmission() throws Exception {
        try (var master = new StubSparkMaster(); var client = new StandaloneRestClient(runContextFactory.of(), config(null, null), master.url())) {
            master.rejectCreate = true;

            var exception = assertThrows(StandaloneRestClient.SubmissionRejectedException.class, () -> client.create(SUBMISSION));
            assertThat(exception.getMessage(), containsString("STANDBY"));
        }
    }

    @Test
    void sparkErrorResponseIsAnUnexpectedResponse() throws Exception {
        try (var master = new StubSparkMaster(); var client = new StandaloneRestClient(runContextFactory.of(), config(null, null), master.url())) {
            master.errorOnCreate = true;

            var exception = assertThrows(StandaloneRestClient.UnexpectedResponseException.class, () -> client.create(SUBMISSION));
            assertThat(exception.getMessage(), containsString("HTTP 400"));
            assertThat(exception.getMessage(), containsString("Malformed request"));
        }
    }

    @Test
    void gatewayTimeoutIsNotAnUnexpectedResponse() throws Exception {
        try (var master = new StubSparkMaster(); var client = new StandaloneRestClient(runContextFactory.of(), config(null, null), master.url())) {
            master.gatewayTimeoutOnCreate = true;

            // a proxy may have forwarded the request, so whether a driver exists stays unknown
            var exception = assertThrows(IOException.class, () -> client.create(SUBMISSION));
            assertThat(exception, not(instanceOf(StandaloneRestClient.UnexpectedResponseException.class)));
            assertThat(exception.getMessage(), containsString("HTTP 504"));
        }
    }

    @Test
    void anotherServiceIsAnUnexpectedResponseWithATruncatedBody() throws Exception {
        try (var master = new StubSparkMaster(); var client = new StandaloneRestClient(runContextFactory.of(), config(null, null), master.url() + "/long-html")) {
            var exception = assertThrows(StandaloneRestClient.UnexpectedResponseException.class, () -> client.status(StubSparkMaster.SUBMISSION_ID));

            assertThat(exception.getMessage(), containsString("HTTP 404"));
            assertThat(exception.getMessage(), containsString("(truncated)"));
            assertThat(exception.getMessage().length(), lessThan(StandaloneRestClient.MAX_BODY_IN_MESSAGE + 200));
        }
    }

    @Test
    void oversizedBodyIsAnUnexpectedResponse() throws Exception {
        try (var master = new StubSparkMaster(); var client = new StandaloneRestClient(runContextFactory.of(), config(null, null), master.url() + "/huge")) {
            var exception = assertThrows(StandaloneRestClient.UnexpectedResponseException.class, () -> client.status(StubSparkMaster.SUBMISSION_ID));

            assertThat(exception.getMessage(), containsString("larger than"));
        }
    }

    @Test
    void endlessBodyIsAbortedInsteadOfDrained() throws Exception {
        try (var master = new StubSparkMaster(); var client = client(master.url() + "/endless", null, null)) {
            var exception = assertTimeoutPreemptively(
                Duration.ofSeconds(5),
                () -> assertThrows(StandaloneRestClient.UnexpectedResponseException.class, () -> client.status(StubSparkMaster.SUBMISSION_ID))
            );

            assertThat(exception.getMessage(), containsString("larger than"));
        }
    }

    @Test
    void statusParsesTheDriverState() throws Exception {
        try (var master = new StubSparkMaster().states("RUNNING"); var client = new StandaloneRestClient(runContextFactory.of(), config(null, null), master.url())) {
            var status = client.status(StubSparkMaster.SUBMISSION_ID);

            assertThat(status.found(), is(true));
            assertThat(status.state(), is(DriverState.RUNNING));
            assertThat(status.workerHostPort(), is("172.18.0.3:35000"));
            assertThat(master.statusRequests, contains(StubSparkMaster.SUBMISSION_ID));
        }
    }

    @Test
    void statusMapsAnUnknownStateToUnknown() throws Exception {
        try (var master = new StubSparkMaster().states("SOME_FUTURE_STATE"); var client = new StandaloneRestClient(runContextFactory.of(), config(null, null), master.url())) {
            assertThat(client.status(StubSparkMaster.SUBMISSION_ID).state(), is(DriverState.UNKNOWN));
        }
    }

    @Test
    void statusReportsAnUnknownDriver() throws Exception {
        try (var master = new StubSparkMaster(); var client = new StandaloneRestClient(runContextFactory.of(), config(null, null), master.url())) {
            master.driverFound = false;

            var status = client.status(StubSparkMaster.SUBMISSION_ID);
            assertThat(status.found(), is(false));
            assertThat(status.state(), nullValue());
        }
    }

    @Test
    void killRequestsTheDriverKill() throws Exception {
        try (var master = new StubSparkMaster(); var client = new StandaloneRestClient(runContextFactory.of(), config(null, null), master.url())) {
            assertThat(client.kill(StubSparkMaster.SUBMISSION_ID), is(true));
            assertThat(master.killRequests, contains(StubSparkMaster.SUBMISSION_ID));
        }
    }

    @Test
    void requestsGoThroughAnAuthenticatingProxy() throws Exception {
        try (var master = new StubSparkMaster().states("RUNNING"); var proxy = new StubBasicAuthProxy("kestra", "s3cr3t-pass")) {
            try (var client = client(master.url(), proxy(proxy, "kestra", "s3cr3t-pass"), null)) {
                assertThat(client.create(SUBMISSION), is(StubSparkMaster.SUBMISSION_ID));
                assertThat(client.status(StubSparkMaster.SUBMISSION_ID).state(), is(DriverState.RUNNING));
                assertThat(client.kill(StubSparkMaster.SUBMISSION_ID), is(true));
            }

            assertThat(master.createBodies, hasSize(1));
            assertThat(master.statusRequests, hasSize(1));
            assertThat(master.killRequests, hasSize(1));
            assertThat(
                proxy.relayed,
                contains("POST /v1/submissions/create", "GET /v1/submissions/status/" + StubSparkMaster.SUBMISSION_ID, "POST /v1/submissions/kill/" + StubSparkMaster.SUBMISSION_ID)
            );
            // the proxy challenged the client before accepting it
            assertThat(proxy.refused, not(empty()));
        }
    }

    @Test
    void wrongProxyCredentialsAreNotDeliveredAndNeverLeak() throws Exception {
        try (var master = new StubSparkMaster(); var proxy = new StubBasicAuthProxy("kestra", "s3cr3t-pass")) {
            try (var client = client(master.url(), proxy(proxy, "kestra", "wrong-password"), null)) {
                var exception = assertThrows(StandaloneRestClient.NotDeliveredException.class, () -> client.create(SUBMISSION));

                assertThat(exception.getMessage(), containsString("HTTP 407"));
                assertThat(exception.getMessage(), not(containsString("wrong-password")));
                assertThat(exception.getMessage(), not(containsString("s3cr3t-pass")));
            }

            assertThat(master.createBodies, empty());
        }
    }

    @Test
    void refusedConnectTunnelIsNotDelivered() throws Exception {
        try (var master = new StubSparkMaster(); var proxy = new StubBasicAuthProxy("kestra", "s3cr3t-pass")) {
            // an https:// target is reached through a CONNECT tunnel
            var httpsUrl = master.url().replace("http://", "https://");
            try (var client = client(httpsUrl, proxy(proxy, "kestra", "wrong-password"), null)) {
                var exception = assertThrows(StandaloneRestClient.NotDeliveredException.class, () -> client.create(SUBMISSION));

                assertThat(exception.getMessage(), containsString("HTTP 407"));
                assertThat(exception.getMessage(), not(containsString("wrong-password")));
            }

            assertThat(proxy.refused, everyItem(startsWith("CONNECT ")));
            assertThat(proxy.refused, not(empty()));
            assertThat(proxy.relayed, empty());
            assertThat(master.createBodies, empty());
        }
    }

    @Test
    void missingProxyCredentialsAreNotDelivered() throws Exception {
        try (var master = new StubSparkMaster(); var proxy = new StubBasicAuthProxy("kestra", "s3cr3t-pass")) {
            try (var client = client(master.url(), proxy(proxy, null, null), null)) {
                assertThrows(StandaloneRestClient.NotDeliveredException.class, () -> client.status(StubSparkMaster.SUBMISSION_ID));
            }

            assertThat(master.statusRequests, empty());
        }
    }

    @Test
    void refusedConnectionIsNotDelivered() throws Exception {
        // nothing listens on this port
        try (var client = client("http://localhost:1", null, null)) {
            assertThrows(StandaloneRestClient.NotDeliveredException.class, () -> client.create(SUBMISSION));
        }
    }

    @Test
    void unknownHostIsNotDelivered() throws Exception {
        try (var client = client("http://spark-master.invalid:6066", null, null)) {
            assertThrows(StandaloneRestClient.NotDeliveredException.class, () -> client.create(SUBMISSION));
        }
    }

    @Test
    void readTimeoutIsAnUnknownOutcome() throws Exception {
        try (var master = new StubSparkMaster()) {
            master.createDelayMillis = 4_000;

            try (var client = client(master.url(), null, Duration.ofSeconds(1))) {
                // the request reached the Master, so a driver may exist
                var exception = assertThrows(IOException.class, () -> client.create(SUBMISSION));
                assertThat(exception, not(instanceOf(StandaloneRestClient.NotDeliveredException.class)));
            }
        }
    }

    private StandaloneRestClient client(String restUrl, ProxyConfiguration proxy, Duration readIdleTimeout) throws Exception {
        return new StandaloneRestClient(runContextFactory.of(), config(proxy, readIdleTimeout), restUrl);
    }

    private static ProxyConfiguration proxy(StubBasicAuthProxy proxy, String username, String password) {
        return ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.HTTP))
            .address(Property.ofValue("localhost"))
            .port(Property.ofValue(proxy.port()))
            .username(username == null ? null : Property.ofValue(username))
            .password(password == null ? null : Property.ofValue(password))
            .build();
    }

    static HttpConfiguration config(ProxyConfiguration proxy, Duration readIdleTimeout) {
        return HttpConfiguration.builder()
            .proxy(proxy)
            .timeout(
                TimeoutConfiguration.builder()
                    .connectTimeout(Property.ofValue(Duration.ofSeconds(10)))
                    .readIdleTimeout(Property.ofValue(readIdleTimeout == null ? Duration.ofSeconds(30) : readIdleTimeout))
                    .build()
            )
            .allowFailed(Property.ofValue(true))
            .build();
    }
}
