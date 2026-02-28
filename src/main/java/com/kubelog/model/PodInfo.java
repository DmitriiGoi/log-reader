package com.kubelog.model;

import java.util.List;

/**
 * Lightweight representation of a Kubernetes pod for the UI sidebar.
 * Uses a Java record for immutability and compact syntax.
 */
public record PodInfo(
        String cluster,
        String namespace,
        String name,
        String phase,
        List<String> containers,
        String nodeName,
        String startTime
) {

    /**
     * Convenience: is the pod in a Running phase?
     */
    public boolean isRunning() {
        return "Running".equalsIgnoreCase(phase);
    }

    /**
     * Display name for UI: "cluster / namespace / pod"
     */
    public String displayName() {
        return "%s / %s / %s".formatted(cluster, namespace, name);
    }
}
