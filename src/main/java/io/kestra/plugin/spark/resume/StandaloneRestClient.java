package io.kestra.plugin.spark.resume;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.Proxy;
import java.net.URI;
import java.net.URLEncoder;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Optional;
import java.util.concurrent.CancellationException;

import javax.net.ssl.SSLHandshakeException;

import org.apache.hc.client5.http.ConnectTimeoutException;
import org.apache.hc.core5.http.io.EofSensorInputStream;
import org.apache.spark.launcher.SparkLauncher;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.http.HttpRequest;
import io.kestra.core.http.client.HttpClient;
import io.kestra.core.http.client.HttpClientException;
import io.kestra.core.http.client.configurations.HttpConfiguration;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.http.client.configurations.TimeoutConfiguration;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.JacksonMapper;

/**
 * Client for the Spark standalone Master REST API (protocol {@code v1}), the one {@code spark-submit} uses in cluster mode.
 */
public class StandaloneRestClient implements AutoCloseable {
    private static final ObjectMapper MAPPER = JacksonMapper.ofJson();
    private static final String PROTOCOL_VERSION = "v1";
    // Spark answers with small JSON messages, anything bigger comes from another service
    static final int MAX_BODY_BYTES = 1024 * 1024;
    static final int MAX_BODY_IN_MESSAGE = 500;

    private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration READ_IDLE_TIMEOUT = Duration.ofSeconds(30);

    private final URI submissionsUri;
    private final HttpClient httpClient;
    // sent on the create call only: its body is not repeatable, so Apache cannot answer a 407 challenge
    private final String proxyAuthorization;

    /**
     * @param proxy HTTP proxy to go through, or {@code null} to contact the Master directly
     */
    public StandaloneRestClient(RunContext runContext, ProxyConfiguration proxy, String restUrl) throws IllegalVariableEvaluationException {
        this(runContext, proxy, restUrl, READ_IDLE_TIMEOUT);
    }

    StandaloneRestClient(RunContext runContext, ProxyConfiguration proxy, String restUrl, Duration readIdleTimeout) throws IllegalVariableEvaluationException {
        this.submissionsUri = URI.create(stripTrailingSlash(restUrl) + "/" + PROTOCOL_VERSION + "/submissions/");
        this.proxyAuthorization = proxyAuthorization(runContext, proxy, submissionsUri);
        this.httpClient = new HttpClient(
            runContext,
            HttpConfiguration.builder()
                .proxy(proxy)
                .timeout(
                    TimeoutConfiguration.builder()
                        .connectTimeout(Property.ofValue(CONNECT_TIMEOUT))
                        .readIdleTimeout(Property.ofValue(readIdleTimeout))
                        .build()
                )
                // a redirect would send the create call to another host, or turn it into a GET
                .followRedirects(Property.ofValue(false))
                // HTTP errors are analyzed here
                .allowFailed(Property.ofValue(true))
                .build()
        );
    }

    // Validates the proxy once, then returns the Basic header to send preemptively, or null when none applies
    static String proxyAuthorization(RunContext runContext, ProxyConfiguration proxy, URI target) throws IllegalVariableEvaluationException {
        if (proxy == null) {
            return null;
        }

        var rAddress = runContext.render(proxy.getAddress()).as(String.class).filter(value -> !value.isBlank());
        if (rAddress.isEmpty()) {
            // the HTTP client ignores a proxy without address
            return null;
        }

        var rType = runContext.render(proxy.getType()).as(Proxy.Type.class).orElse(Proxy.Type.DIRECT);
        if (rType != Proxy.Type.HTTP) {
            throw new IllegalArgumentException("`proxy.type` must be `HTTP` when `proxy.address` is set: other proxy types are not supported.");
        }

        var rPort = runContext.render(proxy.getPort()).as(Integer.class);
        if (rPort.isEmpty()) {
            throw new IllegalArgumentException("`proxy.port` is required when `proxy.address` is set.");
        }
        if (rPort.get() < 1 || rPort.get() > 65535) {
            throw new IllegalArgumentException("`proxy.port` must be between 1 and 65535, got %d.".formatted(rPort.get()));
        }

        var rUsername = runContext.render(proxy.getUsername()).as(String.class);
        var rPassword = runContext.render(proxy.getPassword()).as(String.class);
        if (rUsername.isPresent() != rPassword.isPresent()) {
            throw new IllegalArgumentException("`proxy.username` and `proxy.password` must be set together.");
        }

        // not over https://, where the header would travel inside the tunnel to the Master
        if (rUsername.isEmpty() || !"http".equalsIgnoreCase(target.getScheme())) {
            return null;
        }

        return "Basic " + Base64.getEncoder().encodeToString((rUsername.get() + ":" + rPassword.get()).getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Submits a driver in cluster mode and returns its submission id.
     */
    public String create(ClusterSubmission submission) throws IOException, InterruptedException {
        var body = new LinkedHashMap<String, Object>();
        body.put("action", "CreateSubmissionRequest");
        body.put("clientSparkVersion", clientSparkVersion());
        body.put("appResource", submission.appResource());
        body.put("mainClass", submission.mainClass());
        body.put("appArgs", submission.appArgs());
        body.put("sparkProperties", submission.sparkProperties());
        body.put("environmentVariables", submission.environmentVariables());

        // Non-repeatable on purpose (a stream, not a string): Apache never resends a non-repeatable entity, so the create call is never retried
        var requestBuilder = HttpRequest.builder()
            .uri(submissionsUri.resolve("create"))
            .method("POST")
            .body(
                HttpRequest.InputStreamRequestBody.builder()
                    .contentType("application/json")
                    .charset(StandardCharsets.UTF_8)
                    .content(new ByteArrayInputStream(MAPPER.writeValueAsBytes(body)))
                    .build()
            );
        if (proxyAuthorization != null) {
            requestBuilder.addHeader("Proxy-Authorization", proxyAuthorization);
        }

        var request = requestBuilder.build();

        var response = send(request, "CreateSubmissionResponse");
        var submissionId = text(response, "submissionId");
        if (!response.path("success").asBoolean(false) || submissionId == null) {
            throw new SubmissionRejectedException(
                "The Spark Master rejected the submission: %s".formatted(Optional.ofNullable(text(response, "message")).map(StandaloneRestClient::truncate).orElse("no message"))
            );
        }

        return submissionId;
    }

    public DriverStatus status(String submissionId) throws IOException, InterruptedException {
        var request = HttpRequest.builder()
            .uri(submissionsUri.resolve("status/" + encode(submissionId)))
            .method("GET")
            .build();

        var response = send(request, "SubmissionStatusResponse");
        var found = response.path("success").asBoolean(false);

        return new DriverStatus(
            found,
            found ? parseState(text(response, "driverState")) : null,
            text(response, "workerHostPort"),
            Optional.ofNullable(text(response, "message")).map(StandaloneRestClient::truncate).orElse(null)
        );
    }

    /**
     * Requests the Master to kill a driver, returning whether the Master accepted the request.
     */
    public boolean kill(String submissionId) throws IOException, InterruptedException {
        var request = HttpRequest.builder()
            .uri(submissionsUri.resolve("kill/" + encode(submissionId)))
            .method("POST")
            .build();

        return send(request, "KillSubmissionResponse").path("success").asBoolean(false);
    }

    @Override
    public void close() throws IOException {
        httpClient.close();
    }

    private JsonNode send(HttpRequest request, String expectedAction) throws IOException, InterruptedException {
        var captured = execute(request);
        var status = captured.status;
        var bytes = captured.body;
        var body = new String(bytes, 0, Math.min(bytes.length, MAX_BODY_BYTES), StandardCharsets.UTF_8);

        if (status == 407) {
            // never include the proxy configuration here, it holds the credentials
            throw new NotDeliveredException(
                "Proxy authentication failed for the Spark Master REST API at %s (HTTP 407). Check the `proxy` username and password.".formatted(request.getUri())
            );
        }

        // a proxy may have forwarded the request before failing, so the outcome stays unknown
        if (status == 502 || status == 504) {
            throw new IOException(unexpected(request, status, body));
        }
        if (bytes.length > MAX_BODY_BYTES) {
            throw new UnexpectedResponseException(unexpected(request, status, "response larger than " + MAX_BODY_BYTES + " bytes"));
        }

        JsonNode json;
        try {
            json = MAPPER.readTree(body);
        } catch (IOException e) {
            throw new UnexpectedResponseException(unexpected(request, status, body));
        }

        if (json == null || !expectedAction.equals(text(json, "action"))) {
            var message = json == null ? null : text(json, "message");
            throw new UnexpectedResponseException(unexpected(request, status, message != null ? message : body));
        }

        return json;
    }

    private static class OversizedBodyException extends RuntimeException {
        OversizedBodyException() {
            super(null, null, false, false);
        }
    }

    private record Captured(int status, byte[] body) {
    }

    // The body is read inside the consumer as the entity closes after it, and an oversized one aborts the connection
    private Captured execute(HttpRequest request) throws IOException, InterruptedException {
        var holder = new Captured[1];
        var responseReceived = new boolean[1];
        try {
            httpClient.request(request, response ->
            {
                responseReceived[0] = true;
                try (var in = response.getBody()) {
                    var bytes = in == null ? new byte[0] : in.readNBytes(MAX_BODY_BYTES + 1);
                    holder[0] = new Captured(response.getStatus().getCode(), bytes);
                    if (bytes.length > MAX_BODY_BYTES && in instanceof EofSensorInputStream eof) {
                        // closing the stream would drain an endless body
                        eof.abort();
                        throw new OversizedBodyException();
                    }
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
        } catch (OversizedBodyException e) {
            // the body was captured before the abort
        } catch (HttpClientException e) {
            throw classify(request.getUri(), e);
        } catch (IllegalVariableEvaluationException e) {
            throw new IllegalStateException("Unable to render the HTTP client configuration: " + e.getMessage(), e);
        } catch (UncheckedIOException e) {
            throw classify(request.getUri(), e.getCause());
        } catch (CancellationException e) {
            // Apache cancels the connection lease when the thread is interrupted
            Thread.currentThread().interrupt();
            throw new InterruptedException("Interrupted while calling the Spark Master REST API");
        } catch (IllegalArgumentException e) {
            // e.g. a restUrl refused by the allow/deny lists of the HTTP client, raised before anything is sent
            if (responseReceived[0]) {
                throw e;
            }
            throw new NotDeliveredException(
                "The request to the Spark Master REST API at %s was refused before being sent: %s. Check `restUrl`.".formatted(request.getUri(), message(e)), e
            );
        } catch (RuntimeException e) {
            // the Kestra client wraps most IOExceptions (timeouts, unknown host...) in a RuntimeException
            if (hasIOExceptionCause(e)) {
                throw classify(request.getUri(), e);
            }
            throw e;
        }

        return holder[0];
    }

    private static boolean hasIOExceptionCause(Throwable throwable) {
        for (var cause = throwable.getCause(); cause != null; cause = cause.getCause()) {
            if (cause instanceof IOException) {
                return true;
            }
        }
        return false;
    }

    // Only failures that happen before the request is sent are NotDelivered, anything else (e.g. a read timeout) may have reached the Master
    static IOException classify(URI uri, Throwable throwable) {
        var notDelivered = false;
        var root = throwable;
        for (var cause = throwable; cause != null; cause = cause.getCause()) {
            root = cause;
            notDelivered |= cause instanceof ConnectException || cause instanceof ConnectTimeoutException || cause instanceof UnknownHostException
                || cause instanceof NoRouteToHostException || cause instanceof SSLHandshakeException;
        }

        var message = "Unable to reach the Spark Master REST API at %s: %s. Check `restUrl` and `proxy`.".formatted(uri, message(root));
        return notDelivered ? new NotDeliveredException(message, throwable) : new IOException(message, throwable);
    }

    private static String message(Throwable throwable) {
        var type = throwable.getClass().getSimpleName();
        return throwable.getMessage() != null ? type + ": " + throwable.getMessage() : type;
    }

    private static String unexpected(HttpRequest request, int status, String detail) {
        return "Unexpected response from the Spark Master REST API at %s (HTTP %d): %s".formatted(request.getUri(), status, truncate(detail));
    }

    static String truncate(String value) {
        return value.length() <= MAX_BODY_IN_MESSAGE ? value : value.substring(0, MAX_BODY_IN_MESSAGE) + "... (truncated)";
    }

    private static DriverState parseState(String driverState) {
        if (driverState == null) {
            return DriverState.UNKNOWN;
        }

        try {
            return DriverState.valueOf(driverState);
        } catch (IllegalArgumentException e) {
            // a state added by a future Spark version: keep polling
            return DriverState.UNKNOWN;
        }
    }

    private static String text(JsonNode json, String field) {
        var node = json.get(field);
        return node == null || node.isNull() ? null : node.asText();
    }

    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
    }

    private static String stripTrailingSlash(String url) {
        return url.endsWith("/") ? url.substring(0, url.length() - 1) : url;
    }

    private static String clientSparkVersion() {
        return Optional.ofNullable(SparkLauncher.class.getPackage().getImplementationVersion()).orElse("unknown");
    }

    /**
     * The Master answered but refused the submission, so no driver was created.
     */
    public static class SubmissionRejectedException extends IOException {
        public SubmissionRejectedException(String message) {
            super(message);
        }
    }

    /**
     * A server answered with something that is not a valid REST API message, so it did not create a driver.
     */
    public static class UnexpectedResponseException extends IOException {
        public UnexpectedResponseException(String message) {
            super(message);
        }
    }

    /**
     * The request did not reach a server, or a proxy refused it, so no driver was created.
     */
    public static class NotDeliveredException extends IOException {
        public NotDeliveredException(String message) {
            super(message);
        }

        public NotDeliveredException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
