package com.kubelog.service;

import com.kubelog.model.PodInfo;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.client.KubernetesClient;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.scheduler.Schedulers;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Discovers pods across clusters, with results cached for 30s
 * (via Caffeine) to avoid excessive K8s API calls from sidebar refreshes.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class PodDiscoveryService {

    private final ClusterClientManager clientManager;

    /**
     * Discover pods for a single cluster, filtering by namespace and pod name regex.
     * Results are cached by the composite key.
     */
    @Cacheable(value = "podDiscovery", key = "#clusterAlias + ':' + #namespaceRegex + ':' + #podNameRegex")
    public List<PodInfo> discoverPods(String clusterAlias, String namespaceRegex, String podNameRegex) {
        log.debug("Cache miss: discovering pods for cluster={}, nsRegex={}, podRegex={}",
                clusterAlias, namespaceRegex, podNameRegex);

        KubernetesClient client = clientManager.getClient(clusterAlias);
        Pattern nsPattern = compileRegex(namespaceRegex, ".*");
        Pattern podPattern = compileRegex(podNameRegex, ".*");

        return client.pods().inAnyNamespace().list().getItems().stream()
                .filter(pod -> nsPattern.matcher(pod.getMetadata().getNamespace()).matches())
                .filter(pod -> podPattern.matcher(pod.getMetadata().getName()).matches())
                .map(pod -> toPodInfo(clusterAlias, pod))
                .toList();
    }

    /**
     * Discover pods filtered by namespace (exact) and container name regex.
     * Used by the cross-cluster log search feature.
     */
    public List<PodInfo> discoverPodsByContainer(String clusterAlias, String namespace, String containerRegex) {
        log.debug("Discovering pods by container for cluster={}, ns={}, containerRegex={}",
                clusterAlias, namespace, containerRegex);

        KubernetesClient client = clientManager.getClient(clusterAlias);
        Pattern containerPattern = compileRegex(containerRegex, ".*");

        return client.pods().inNamespace(namespace).list().getItems().stream()
                .filter(pod -> "Running".equals(pod.getStatus() != null ? pod.getStatus().getPhase() : ""))
                .filter(pod -> pod.getSpec().getContainers().stream()
                        .anyMatch(c -> containerPattern.matcher(c.getName()).matches()))
                .map(pod -> toPodInfo(clusterAlias, pod))
                .toList();
    }

    /**
     * Reactive version: discover pods across ALL clusters.
     */
    public Flux<PodInfo> discoverPodsAllClusters(String namespaceRegex, String podNameRegex) {
        return Flux.fromIterable(clientManager.getClusterNames())
                .flatMap(cluster -> Flux.defer(() ->
                        Flux.fromIterable(discoverPods(cluster, namespaceRegex, podNameRegex)))
                        .subscribeOn(Schedulers.boundedElastic()));
    }

    /**
     * List all namespaces for a given cluster.
     */
    @Cacheable(value = "namespaceDiscovery", key = "#clusterAlias")
    public List<String> listNamespaces(String clusterAlias) {
        KubernetesClient client = clientManager.getClient(clusterAlias);
        return client.namespaces().list().getItems().stream()
                .map(ns -> ns.getMetadata().getName())
                .sorted()
                .toList();
    }

    /**
     * List namespaces across multiple clusters (union, deduplicated).
     */
    public List<String> listNamespacesForClusters(List<String> clusterAliases) {
        Set<String> allNamespaces = new LinkedHashSet<>();
        for (String alias : clusterAliases) {
            try {
                allNamespaces.addAll(listNamespaces(alias));
            } catch (Exception e) {
                log.warn("Failed to list namespaces for cluster '{}': {}", alias, e.getMessage());
            }
        }
        return allNamespaces.stream().sorted().toList();
    }

    private PodInfo toPodInfo(String cluster, Pod pod) {
        List<String> containerNames = pod.getSpec().getContainers().stream()
                .map(c -> c.getName())
                .toList();

        String phase = pod.getStatus() != null ? pod.getStatus().getPhase() : "Unknown";
        String nodeName = pod.getSpec().getNodeName();
        String startTime = pod.getStatus() != null && pod.getStatus().getStartTime() != null
                ? pod.getStatus().getStartTime()
                : "";

        return new PodInfo(
                cluster,
                pod.getMetadata().getNamespace(),
                pod.getMetadata().getName(),
                phase,
                containerNames,
                nodeName != null ? nodeName : "",
                startTime
        );
    }

    private Pattern compileRegex(String regex, String defaultRegex) {
        if (regex == null || regex.isBlank()) {
            regex = defaultRegex;
        }
        try {
            return Pattern.compile(regex);
        } catch (Exception e) {
            log.warn("Invalid regex '{}', falling back to '{}': {}", regex, defaultRegex, e.getMessage());
            return Pattern.compile(defaultRegex);
        }
    }
}
