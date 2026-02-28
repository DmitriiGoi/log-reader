package com.kubelog.service;

import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.ExecWatch;
import io.fabric8.kubernetes.client.dsl.LogWatch;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.FluxSink;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.regex.Pattern;

/**
 * Core service for streaming live pod logs, searching pod logs by content,
 * executing file search/browse commands inside pods via the Kubernetes exec API.
 * <p>
 * All blocking InputStream reads are offloaded to Schedulers.boundedElastic()
 * to prevent blocking the Netty event loop.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class LogStreamingService {

    private final ClusterClientManager clientManager;

    // ──────────────────────────────────────────────
    //  LIVE LOG STREAMING (Watch Log API)
    // ──────────────────────────────────────────────

    public Flux<String> streamPodLogs(String cluster, String namespace, String pod,
                                      String container, int tailLines) {
        return Flux.<String>create(sink -> {
            try {
                KubernetesClient client = clientManager.getClient(cluster);

                var podResource = client.pods()
                        .inNamespace(namespace)
                        .withName(pod);

                var loggable = (container != null && !container.isBlank())
                        ? podResource.inContainer(container)
                        : podResource;

                LogWatch logWatch;
                if (tailLines > 0) {
                    logWatch = loggable.tailingLines(tailLines).watchLog();
                } else {
                    logWatch = loggable.watchLog();
                }

                sink.onDispose(() -> {
                    log.debug("Closing LogWatch for {}/{}/{}", cluster, namespace, pod);
                    logWatch.close();
                });

                InputStream is = logWatch.getOutput();
                try (BufferedReader reader = new BufferedReader(
                        new InputStreamReader(is, StandardCharsets.UTF_8))) {
                    String line;
                    while ((line = reader.readLine()) != null) {
                        if (sink.isCancelled()) break;
                        sink.next(line);
                    }
                    sink.complete();
                }
            } catch (Exception e) {
                if (!sink.isCancelled()) {
                    log.error("Error streaming logs for {}/{}/{}: {}",
                            cluster, namespace, pod, e.getMessage());
                    sink.error(e);
                }
            }
        }, FluxSink.OverflowStrategy.LATEST)
                .subscribeOn(Schedulers.boundedElastic());
    }

    // ──────────────────────────────────────────────
    //  FULL LOG RETRIEVAL (for context viewer)
    // ──────────────────────────────────────────────

    /**
     * Fetch the entire container log as a single String.
     * Used by the context viewer to navigate around a specific line.
     */
    public Mono<String> getFullLog(String cluster, String namespace, String pod, String container) {
        return Mono.fromCallable(() -> {
            KubernetesClient client = clientManager.getClient(cluster);

            var podResource = client.pods()
                    .inNamespace(namespace)
                    .withName(pod);

            var loggable = (container != null && !container.isBlank())
                    ? podResource.inContainer(container)
                    : podResource;

            String logText = loggable.getLog();
            return logText != null ? logText : "";
        }).subscribeOn(Schedulers.boundedElastic());
    }

    // ──────────────────────────────────────────────
    //  LOG SEARCH (fetch full log + grep in Java)
    // ──────────────────────────────────────────────

    /**
     * Search the full container log for a content regex.
     * Returns matching lines prefixed with their 0-based line number:
     * "lineNum|lineContent" so the frontend can offer click-to-context.
     * <p>
     * Fetches the ENTIRE log (no tail limit) via the K8s log API.
     * Works on distroless containers since no exec/grep is needed.
     */
    public Flux<String> searchPodLogs(String cluster, String namespace, String pod,
                                      String container, String contentRegex) {
        return getFullLog(cluster, namespace, pod, container)
                .flatMapMany(logText -> {
                    if (logText.isEmpty()) {
                        return Flux.empty();
                    }
                    Pattern pattern;
                    try {
                        pattern = Pattern.compile(contentRegex, Pattern.CASE_INSENSITIVE);
                    } catch (Exception e) {
                        return Flux.error(new IllegalArgumentException("Invalid regex: " + contentRegex));
                    }

                    String[] lines = logText.split("\n");
                    return Flux.range(0, lines.length)
                            .filter(i -> pattern.matcher(lines[i]).find())
                            .map(i -> i + "|" + lines[i]);
                });
    }

    // ──────────────────────────────────────────────
    //  FILE SEARCH VIA EXEC API
    // ──────────────────────────────────────────────

    public Flux<String> searchFiles(String cluster, String namespace, String pod,
                                    String container, String pathMask, String contentRegex) {
        return Flux.<String>create(sink -> {
            ExecWatch execWatch = null;
            try {
                KubernetesClient client = clientManager.getClient(cluster);

                String command = buildSearchCommand(pathMask, contentRegex);
                log.debug("Exec in {}/{}/{}: {}", cluster, namespace, pod, command);

                var podResource = client.pods()
                        .inNamespace(namespace)
                        .withName(pod);

                var execable = (container != null && !container.isBlank())
                        ? podResource.inContainer(container)
                        : podResource;

                execWatch = execable
                        .redirectingOutput()
                        .redirectingError()
                        .exec("sh", "-c", command);

                ExecWatch finalWatch = execWatch;
                sink.onDispose(() -> finalWatch.close());

                InputStream is = execWatch.getOutput();
                try (BufferedReader reader = new BufferedReader(
                        new InputStreamReader(is, StandardCharsets.UTF_8))) {
                    String line;
                    while ((line = reader.readLine()) != null) {
                        if (sink.isCancelled()) break;
                        sink.next(line);
                    }
                }

                InputStream errStream = execWatch.getError();
                if (errStream != null) {
                    try (BufferedReader errReader = new BufferedReader(
                            new InputStreamReader(errStream, StandardCharsets.UTF_8))) {
                        String errLine;
                        while ((errLine = errReader.readLine()) != null) {
                            if (sink.isCancelled()) break;
                            sink.next("[STDERR] " + errLine);
                        }
                    }
                }

                try {
                    Integer exitCode = execWatch.exitCode().get(
                            30, java.util.concurrent.TimeUnit.SECONDS);
                    if (exitCode != null && exitCode != 0) {
                        sink.next("[EXIT CODE: " + exitCode + "]");
                    }
                } catch (Exception e) {
                    log.debug("Could not retrieve exit code: {}", e.getMessage());
                }

                sink.complete();
            } catch (Exception e) {
                if (!sink.isCancelled()) {
                    log.error("Error executing file search in {}/{}/{}: {}",
                            cluster, namespace, pod, e.getMessage());
                    sink.error(e);
                }
            } finally {
                if (execWatch != null) {
                    try { execWatch.close(); } catch (Exception ignored) {}
                }
            }
        }, FluxSink.OverflowStrategy.BUFFER)
                .subscribeOn(Schedulers.boundedElastic());
    }

    // ──────────────────────────────────────────────
    //  DIRECTORY LISTING VIA EXEC
    // ──────────────────────────────────────────────

    public Flux<String> listDirectory(String cluster, String namespace, String pod,
                                      String container, String dirPath) {
        String safePath = sanitizePath(dirPath);
        String command = "ls -lhA --time-style=long-iso '%s' 2>/dev/null || ls -lhA '%s' 2>/dev/null"
                .formatted(safePath, safePath);
        return execCommandInternal(cluster, namespace, pod, container, command);
    }

    public Flux<String> previewFile(String cluster, String namespace, String pod,
                                    String container, String filePath, int lines) {
        String safePath = filePath.replaceAll("[^a-zA-Z0-9._/\\-]", "");
        String command = "head -%d '%s' 2>/dev/null".formatted(Math.min(lines, 100), safePath);
        return execCommandInternal(cluster, namespace, pod, container, command);
    }

    public Flux<String> execCommand(String cluster, String namespace, String pod,
                                    String container, String command) {
        validateReadOnlyCommand(command);
        return execCommandInternal(cluster, namespace, pod, container, command);
    }

    // ──────────────────────────────────────────────
    //  PRIVATE HELPERS
    // ──────────────────────────────────────────────

    private Flux<String> execCommandInternal(String cluster, String namespace, String pod,
                                             String container, String command) {
        return Flux.<String>create(sink -> {
            ExecWatch execWatch = null;
            try {
                KubernetesClient client = clientManager.getClient(cluster);
                log.debug("Exec command in {}/{}/{}: {}", cluster, namespace, pod, command);

                var podResource = client.pods()
                        .inNamespace(namespace)
                        .withName(pod);

                var execable = (container != null && !container.isBlank())
                        ? podResource.inContainer(container)
                        : podResource;

                execWatch = execable
                        .redirectingOutput()
                        .redirectingError()
                        .exec("sh", "-c", command);

                ExecWatch finalWatch = execWatch;
                sink.onDispose(() -> finalWatch.close());

                InputStream is = execWatch.getOutput();
                try (BufferedReader reader = new BufferedReader(
                        new InputStreamReader(is, StandardCharsets.UTF_8))) {
                    String line;
                    while ((line = reader.readLine()) != null) {
                        if (sink.isCancelled()) break;
                        sink.next(line);
                    }
                }
                sink.complete();
            } catch (Exception e) {
                if (!sink.isCancelled()) {
                    sink.error(e);
                }
            } finally {
                if (execWatch != null) {
                    try { execWatch.close(); } catch (Exception ignored) {}
                }
            }
        }, FluxSink.OverflowStrategy.BUFFER)
                .subscribeOn(Schedulers.boundedElastic());
    }

    private String buildSearchCommand(String pathMask, String contentRegex) {
        String sanitizedPath = sanitizePath(pathMask);
        String dir;
        String namePattern;
        int lastSlash = sanitizedPath.lastIndexOf('/');
        if (lastSlash > 0) {
            dir = sanitizedPath.substring(0, lastSlash);
            namePattern = sanitizedPath.substring(lastSlash + 1);
        } else {
            dir = "/";
            namePattern = sanitizedPath;
        }

        StringBuilder cmd = new StringBuilder();
        cmd.append("find ").append(dir).append(" -type f");
        if (!namePattern.equals("*") && !namePattern.isBlank()) {
            cmd.append(" -name '").append(namePattern).append("'");
        }
        cmd.append(" -maxdepth 5");
        cmd.append(" 2>/dev/null | head -1000");

        if (contentRegex != null && !contentRegex.isBlank()) {
            String sanitizedContent = sanitizeRegex(contentRegex);
            cmd.append(" | xargs grep -l -E -- '")
                    .append(sanitizedContent)
                    .append("' 2>/dev/null | head -500");
        }
        return cmd.toString();
    }

    private String sanitizePath(String path) {
        if (path == null || path.isBlank()) return "/var/log";
        return path.replaceAll("[^a-zA-Z0-9._\\-/*?]", "");
    }

    private String sanitizeRegex(String regex) {
        if (regex == null) return "";
        return regex.replace("'", "'\\''").replaceAll("[;|&`$()]", "");
    }

    private void validateReadOnlyCommand(String command) {
        Pattern dangerous = Pattern.compile(
                "\\b(rm|mv|dd|mkfs|format|chmod|chown|shutdown|reboot|kill|pkill|wget|curl.*-o|>|>>)\\b",
                Pattern.CASE_INSENSITIVE);
        if (dangerous.matcher(command).find()) {
            throw new IllegalArgumentException("Command rejected: potentially destructive operation");
        }
    }
}
