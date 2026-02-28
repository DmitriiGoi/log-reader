package com.kubelog.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Binds the kubelog.clusters section from application.yml.
 *
 * Each key in the map is a cluster alias (e.g. "local", "remote-prod").
 * Each value describes how to connect to that cluster.
 */
@Data
@ConfigurationProperties(prefix = "kubelog")
public class ClusterProperties {

    /**
     * Map of cluster alias -> cluster connection settings.
     */
    private Map<String, ClusterEntry> clusters = new LinkedHashMap<>();

    /**
     * Default namespace regex filter applied on initial load.
     */
    private String defaultNamespaceRegex = ".*";

    @Data
    public static class ClusterEntry {
        /**
         * If true, the client is built from the in-cluster service account
         * or the local ~/.kube/config. url/token/trustCerts are ignored.
         */
        private boolean autoDetect = false;

        /**
         * API server URL for remote clusters.
         */
        private String url;

        /**
         * Bearer token (service account token) for remote clusters.
         */
        private String token;

        /**
         * Whether to trust all certificates (skip TLS verification).
         */
        private boolean trustCerts = false;
    }
}
