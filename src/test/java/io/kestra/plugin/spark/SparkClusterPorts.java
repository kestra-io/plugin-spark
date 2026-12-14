package io.kestra.plugin.spark;

/**
 * Host ports of the Spark cluster started by docker-compose-ci.yml.
 * <p>
 * Docker picks the host ports, so they are read from SPARK_MASTER_PORT / SPARK_REST_PORT.
 * Locally, run .github/setup-unit.sh and export the values it prints before running the tests.
 * The fallbacks only match a cluster started with those legacy fixed ports.
 */
final class SparkClusterPorts {
    private SparkClusterPorts() {
    }

    static String masterUrl() {
        return "spark://localhost:" + port("SPARK_MASTER_PORT", "37077");
    }

    static String restUrl() {
        return "http://localhost:" + port("SPARK_REST_PORT", "36066");
    }

    private static String port(String env, String fallback) {
        var value = System.getenv(env);
        return value == null || value.isBlank() ? fallback : value.trim();
    }
}
