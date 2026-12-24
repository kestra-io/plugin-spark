package io.kestra.plugin.spark;

import java.io.ByteArrayInputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.NamespaceFiles;
import io.kestra.core.models.tasks.RunnableTaskException;
import io.kestra.core.models.validations.ModelValidator;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.JacksonMapper;
import io.kestra.core.storages.StorageInterface;
import io.kestra.core.tenant.TenantService;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;
import io.kestra.plugin.core.runner.Process;
import io.kestra.plugin.scripts.exec.scripts.models.RunnerType;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class AbstractSubmitTest {
    @Inject
    private RunContextFactory runContextFactory;

    @Inject
    private StorageInterface storageInterface;

    @Inject
    private ModelValidator modelValidator;

    @Test
    void existingYamlStillBinds() throws Exception {
        var task = JacksonMapper.ofYaml().readValue("""
            id: %s
            type: io.kestra.plugin.spark.JarSubmit
            master: local[*]
            mainClass: spark.samples.App
            mainResource: kestra:///app.jar
            runner: PROCESS
            docker:
              image: custom:1
            containerImage: custom:2
            env:
              MY_VAR: value
            """.formatted(IdUtils.create()), JarSubmit.class);
        var runContext = runContextFactory.of(Map.of());

        assertThat(modelValidator.isValid(task).isEmpty(), is(true));
        assertThat(task.getRunner(), is(RunnerType.PROCESS));
        assertThat(task.getDocker().getImage(), is("custom:1"));
        assertThat(runContext.render(task.getContainerImage()).as(String.class).orElseThrow(() -> new IllegalStateException("`containerImage` did not bind")), is("custom:2"));
        assertThat(runContext.render(task.getEnv()).asMap(String.class, String.class), is(Map.of("MY_VAR", "value")));
    }

    @Test
    void toStringDoesNotExposeEnvSecrets() {
        var task = JarSubmit.builder()
            .id(IdUtils.create())
            .type(JarSubmit.class.getName())
            .env(Property.ofValue(Map.of("AWS_SECRET_ACCESS_KEY", "super-secret-value")))
            .build();

        assertThat(task.toString(), not(containsString("super-secret-value")));
    }

    @Test
    void beforeCommandsRunAndSparkSubmitKeepsEveryArgument() throws Exception {
        var task = fakeSubmit(List.of("chmod +x fake-submit.sh")).build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());

        var output = task.run(runContext);

        assertThat(output.getExitCode(), is(0));
        try (var args = runContext.storage().getFile(output.getOutputFiles().get("args.txt"))) {
            var lines = new String(args.readAllBytes(), StandardCharsets.UTF_8).lines().toList();
            assertThat(lines, hasItems("--master", "local[*]", "it's a test", "$HOME"));
        }
    }

    @Test
    void envReachesSparkSubmit() throws Exception {
        var task = fakeSubmit(List.of("chmod +x fake-submit.sh"))
            .inputFiles(Map.of("fake-submit.sh", "printf '%s\\n' \"$MY_VAR\" > args.txt"))
            .env(Property.ofExpression("""
                {"MY_VAR": "{{ inputs.text }}"}"""))
            .build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of("text", "from input"));

        var output = task.run(runContext);

        try (var args = runContext.storage().getFile(output.getOutputFiles().get("args.txt"))) {
            assertThat(new String(args.readAllBytes(), StandardCharsets.UTF_8).strip(), is("from input"));
        }
    }

    @Test
    void failingBeforeCommandStopsTheRunBeforeSparkSubmit() throws Exception {
        // without set -e the next line makes the script executable and the run succeeds
        var task = fakeSubmit(List.of("false", "chmod +x fake-submit.sh")).build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());

        var error = assertThrows(RunnableTaskException.class, () -> task.run(runContext));

        assertThat(error.getMessage(), containsString("exit code 1"));
    }

    @Test
    void resumeRejectsTaskRunnerOnlyProperties() throws Exception {
        for (var property : List.of("beforeCommands", "inputFiles", "namespaceFiles", "outputFiles")) {
            var builder = JarSubmit.builder()
                .id(IdUtils.create())
                .type(JarSubmit.class.getName())
                .master(Property.ofValue("spark://localhost:7077"))
                .deployMode(Property.ofValue(AbstractSubmit.DeployMode.CLUSTER))
                .resume(Property.ofValue(true))
                .mainClass(Property.ofValue("spark.samples.App"))
                .mainResource(Property.ofValue("https://example.com/app.jar"));
            switch (property) {
                case "beforeCommands" -> builder.beforeCommands(Property.ofValue(List.of("echo prepared")));
                case "inputFiles" -> builder.inputFiles(Map.of("data.csv", "a,b"));
                case "namespaceFiles" -> builder.namespaceFiles(NamespaceFiles.builder().build());
                default -> builder.outputFiles(Property.ofValue(List.of("out.csv")));
            }
            var task = builder.build();
            var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());

            var error = assertThrows(IllegalArgumentException.class, () -> task.run(runContext), "`%s` was not rejected".formatted(property));

            assertThat(error.getMessage(), containsString("not supported with `resume: true`"));
        }
    }

    private JarSubmit.JarSubmitBuilder<?, ?> fakeSubmit(List<String> beforeCommands) throws Exception {
        var jar = storageInterface.put(TenantService.MAIN_TENANT, null, URI.create("/file/storage/%s/app.jar".formatted(IdUtils.create())), new ByteArrayInputStream(new byte[0]));
        return JarSubmit.builder()
            .id(IdUtils.create())
            .type(JarSubmit.class.getName())
            .taskRunner(Process.instance())
            .master(Property.ofValue("local[*]"))
            .mainClass(Property.ofValue("spark.samples.App"))
            .mainResource(Property.ofValue(jar.toString()))
            .args(Property.ofValue(List.of("it's a test", "$HOME")))
            .inputFiles(Map.of("fake-submit.sh", "printf '%s\\n' \"$@\" > args.txt"))
            .beforeCommands(Property.ofValue(beforeCommands))
            .sparkSubmitPath(Property.ofValue("./fake-submit.sh"))
            .outputFiles(Property.ofValue(List.of("args.txt")));
    }
}
