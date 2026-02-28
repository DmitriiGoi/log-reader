package com.kubelog.controller;

import com.kubelog.model.PodInfo;
import com.kubelog.service.ClusterClientManager;
import com.kubelog.service.LogStreamingService;
import com.kubelog.service.PodDiscoveryService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.regex.Pattern;

@Slf4j
@RestController
@RequestMapping("/api")
@RequiredArgsConstructor
public class LogController {

    private final PodDiscoveryService podDiscoveryService;
    private final LogStreamingService logStreamingService;
    private final ClusterClientManager clientManager;

    private static final DateTimeFormatter TIME_FMT = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");

    // ──────────────────────────────────────────────
    //  POD DISCOVERY
    // ──────────────────────────────────────────────

    @GetMapping("/pods")
    public List<PodInfo> discoverPods(
            @RequestParam(defaultValue = "cdc") String cluster,
            @RequestParam(defaultValue = ".*") String nsRegex,
            @RequestParam(defaultValue = ".*") String podRegex) {
        return podDiscoveryService.discoverPods(cluster, nsRegex, podRegex);
    }

    @GetMapping("/namespaces")
    public List<String> listNamespaces(@RequestParam(defaultValue = "cdc") String cluster) {
        return podDiscoveryService.listNamespaces(cluster);
    }

    @GetMapping("/namespaces/all")
    public List<String> listNamespacesAll(@RequestParam List<String> clusters) {
        return podDiscoveryService.listNamespacesForClusters(clusters);
    }

    @GetMapping("/clusters")
    public List<String> listClusters() {
        return List.copyOf(clientManager.getClusterNames());
    }

    // ──────────────────────────────────────────────
    //  LIVE LOG STREAMING (SSE)
    // ──────────────────────────────────────────────

    @GetMapping(path = "/logs/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<String>> streamLogs(
            @RequestParam(defaultValue = "cdc") String cluster,
            @RequestParam String ns,
            @RequestParam String pod,
            @RequestParam(required = false) String container,
            @RequestParam(defaultValue = "100") int tailLines) {

        log.info("SSE /api/logs/stream cluster={} ns={} pod={} container={} tail={}",
                cluster, ns, pod, container, tailLines);

        Flux<ServerSentEvent<String>> heartbeat = Flux.interval(Duration.ofSeconds(15))
                .map(tick -> ServerSentEvent.<String>builder().comment("heartbeat").build());

        Flux<ServerSentEvent<String>> logs = logStreamingService
                .streamPodLogs(cluster, ns, pod, container, tailLines)
                .map(line -> sse("log", line))
                .onErrorResume(e -> Flux.just(sse("error", "Stream error: " + e.getMessage())));

        return Flux.merge(logs, heartbeat);
    }

    // ──────────────────────────────────────────────
    //  FULL LOG RETRIEVAL (text/plain for context viewer)
    // ──────────────────────────────────────────────

    /**
     * Returns the entire container log as text/plain.
     * The frontend stores this in memory for instant context navigation.
     */
    @GetMapping(path = "/logs/full", produces = MediaType.TEXT_PLAIN_VALUE)
    public Mono<String> getFullLog(
            @RequestParam(defaultValue = "cdc") String cluster,
            @RequestParam String ns,
            @RequestParam String pod,
            @RequestParam(required = false) String container) {

        log.info("GET /api/logs/full cluster={} ns={} pod={} container={}", cluster, ns, pod, container);
        return logStreamingService.getFullLog(cluster, ns, pod, container);
    }

    // ──────────────────────────────────────────────
    //  CROSS-CLUSTER LOG SEARCH (SSE)
    // ──────────────────────────────────────────────

    /**
     * Search full container logs across clusters for a content regex.
     * Matches are returned as "lineNum|lineContent" so the frontend
     * can offer click-to-context navigation.
     */
    @GetMapping(path = "/logs/search", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<String>> searchLogs(
            @RequestParam List<String> clusters,
            @RequestParam String ns,
            @RequestParam(defaultValue = ".*") String containerRegex,
            @RequestParam String contentRegex) {

        log.info("SSE /api/logs/search clusters={} ns={} containerRegex={} contentRegex={}",
                clusters, ns, containerRegex, contentRegex);

        Flux<ServerSentEvent<String>> searchFlux = Flux.fromIterable(clusters)
                .concatMap(cluster -> {
                    Flux<ServerSentEvent<String>> clusterHeader = Flux.just(
                            sse("cluster-start", "=== Searching cluster: %s ===".formatted(cluster))
                    );

                    Flux<ServerSentEvent<String>> podSearch = Flux.defer(() -> {
                        List<PodInfo> pods;
                        try {
                            pods = podDiscoveryService.discoverPodsByContainer(cluster, ns, containerRegex);
                        } catch (Exception e) {
                            return Flux.just(sse("error", "Error discovering pods in %s: %s"
                                    .formatted(cluster, e.getMessage())));
                        }

                        if (pods.isEmpty()) {
                            return Flux.just(sse("info", "  No matching pods found in %s/%s"
                                    .formatted(cluster, ns)));
                        }

                        return Flux.just(sse("info", "  Found %d matching pod(s)".formatted(pods.size())))
                                .concatWith(Flux.fromIterable(pods).concatMap(pod -> {
                                    Pattern cp = compileRegexSafe(containerRegex);
                                    List<String> matchingContainers = pod.containers().stream()
                                            .filter(c -> cp.matcher(c).matches())
                                            .toList();

                                    return Flux.fromIterable(matchingContainers).concatMap(container -> {
                                        Flux<ServerSentEvent<String>> podHeader = Flux.just(
                                                sse("pod-start",
                                                        "%s|%s|%s|%s|--- %s / %s (container: %s) ---".formatted(
                                                                cluster, ns, pod.name(), container,
                                                                pod.namespace(), pod.name(), container))
                                        );

                                        Flux<ServerSentEvent<String>> results = logStreamingService
                                                .searchPodLogs(cluster, ns, pod.name(), container, contentRegex)
                                                .map(line -> {
                                                    // line is "lineNum|lineContent" from service
                                                    // prepend cluster/ns/pod/container for context nav
                                                    return sse("match",
                                                            "%s|%s|%s|%s|%s".formatted(
                                                                    cluster, ns, pod.name(), container, line));
                                                })
                                                .switchIfEmpty(Flux.just(sse("info", "  (no matches)")))
                                                .onErrorResume(e -> Flux.just(
                                                        sse("error", "  Error: " + e.getMessage())));

                                        return Flux.concat(podHeader, results);
                                    });
                                }));
                    }).subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic());

                    return Flux.concat(clusterHeader, podSearch);
                });

        Flux<ServerSentEvent<String>> footer = Flux.just(sse("done", "=== Search complete ==="));
        return Flux.concat(searchFlux, footer);
    }

    // ──────────────────────────────────────────────
    //  FILE SEARCH / BROWSE / PREVIEW / DOWNLOAD / VIEW
    // ──────────────────────────────────────────────

    @GetMapping(path = "/files/search", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<String>> searchFiles(
            @RequestParam(defaultValue = "cdc") String cluster,
            @RequestParam String ns, @RequestParam String pod,
            @RequestParam(required = false) String container,
            @RequestParam(defaultValue = "/var/log/*") String path,
            @RequestParam(required = false) String content) {

        Flux<ServerSentEvent<String>> header = Flux.just(
                sse("info", "Searching in %s/%s/%s for path='%s' content='%s'..."
                        .formatted(cluster, ns, pod, path, content != null ? content : "")));

        Flux<ServerSentEvent<String>> results = logStreamingService
                .searchFiles(cluster, ns, pod, container, path, content)
                .map(line -> sse("result", line))
                .concatWith(Flux.just(sse("done", "Search complete.")))
                .onErrorResume(e -> Flux.just(sse("error", "Search error: " + e.getMessage())));

        return Flux.concat(header, results);
    }

    @GetMapping(path = "/files/list", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<String>> listFiles(
            @RequestParam(defaultValue = "cdc") String cluster,
            @RequestParam String ns, @RequestParam String pod,
            @RequestParam(required = false) String container,
            @RequestParam(defaultValue = "/var/log") String dir) {

        return logStreamingService.listDirectory(cluster, ns, pod, container, dir)
                .map(line -> sse("file", line))
                .concatWith(Flux.just(sse("done", "Listing complete.")))
                .onErrorResume(e -> Flux.just(sse("error", "Error: " + e.getMessage())));
    }

    @GetMapping(path = "/files/preview", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<String>> previewFile(
            @RequestParam(defaultValue = "cdc") String cluster,
            @RequestParam String ns, @RequestParam String pod,
            @RequestParam(required = false) String container,
            @RequestParam String filePath,
            @RequestParam(defaultValue = "20") int lines) {

        return logStreamingService.previewFile(cluster, ns, pod, container, filePath, lines)
                .map(line -> sse("line", line))
                .concatWith(Flux.just(sse("done", "")))
                .onErrorResume(e -> Flux.just(sse("error", "Error: " + e.getMessage())));
    }

    @GetMapping(path = "/files/download")
    public Mono<ResponseEntity<Flux<DataBuffer>>> downloadFile(
            @RequestParam(defaultValue = "cdc") String cluster,
            @RequestParam String ns, @RequestParam String pod,
            @RequestParam(required = false) String container,
            @RequestParam String filePath) {

        String safePath = filePath.replaceAll("[^a-zA-Z0-9._/\\-]", "");
        String fileName = safePath.contains("/") ? safePath.substring(safePath.lastIndexOf('/') + 1) : safePath;

        Flux<DataBuffer> dataFlux = logStreamingService
                .execCommand(cluster, ns, pod, container, "cat '%s'".formatted(safePath))
                .map(line -> new DefaultDataBufferFactory().wrap((line + "\n").getBytes(StandardCharsets.UTF_8)));

        return Mono.just(ResponseEntity.ok()
                .header(HttpHeaders.CONTENT_DISPOSITION, "attachment; filename=\"%s\"".formatted(fileName))
                .contentType(MediaType.APPLICATION_OCTET_STREAM)
                .body(dataFlux));
    }

    @GetMapping(path = "/files/view", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<String>> viewFile(
            @RequestParam(defaultValue = "cdc") String cluster,
            @RequestParam String ns, @RequestParam String pod,
            @RequestParam(required = false) String container,
            @RequestParam String filePath,
            @RequestParam(defaultValue = "500") int maxLines) {

        String safePath = filePath.replaceAll("[^a-zA-Z0-9._/\\-]", "");
        String command = "cat '%s' 2>/dev/null | head -%d".formatted(safePath, Math.min(maxLines, 5000));

        return logStreamingService.execCommand(cluster, ns, pod, container, command)
                .map(line -> sse("line", line))
                .concatWith(Flux.just(sse("done", "End of file.")))
                .onErrorResume(e -> Flux.just(sse("error", "Error: " + e.getMessage())));
    }

    // ──────────────────────────────────────────────

    private ServerSentEvent<String> sse(String event, String data) {
        return ServerSentEvent.<String>builder()
                .id(LocalTime.now().format(TIME_FMT))
                .event(event).data(data).build();
    }

    private Pattern compileRegexSafe(String regex) {
        try { return Pattern.compile(regex); }
        catch (Exception e) { return Pattern.compile(".*"); }
    }
}
