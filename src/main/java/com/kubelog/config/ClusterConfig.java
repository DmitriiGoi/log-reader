package com.kubelog.config;

import io.fabric8.kubernetes.client.Config;
import io.fabric8.kubernetes.client.ConfigBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientBuilder;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Initializes a KubernetesClient per configured cluster and exposes them
 * as a named map bean for injection into services.
 */
@Slf4j
@Configuration
@EnableConfigurationProperties(ClusterProperties.class)
public class ClusterConfig {

    private final Map<String, KubernetesClient> clients = new LinkedHashMap<>();

    @Bean
    public Map<String, KubernetesClient> kubernetesClients(ClusterProperties props) {
        props.getClusters().forEach((alias, entry) -> {
            try {
                KubernetesClient client = createClient(alias, entry);
                clients.put(alias, client);
                log.info("Initialized KubernetesClient for cluster '{}' -> {}",
                        alias, client.getMasterUrl());
            } catch (Exception e) {
                log.error("Failed to initialize KubernetesClient for cluster '{}': {}",
                        alias, e.getMessage(), e);
            }
        });

        if (clients.isEmpty()) {
            log.warn("No Kubernetes clusters configured. Add entries under kubelog.clusters in application.yml");
        }

        return Map.copyOf(clients);
    }

    private KubernetesClient createClient(String alias, ClusterProperties.ClusterEntry entry) {
        if (entry.isAutoDetect()) {
            log.info("Cluster '{}': auto-detecting from in-cluster config or ~/.kube/config", alias);
            return new KubernetesClientBuilder().build();
        }

        if (entry.getUrl() == null || entry.getUrl().isBlank()) {
            throw new IllegalArgumentException(
                    "Cluster '%s' has autoDetect=false but no URL configured".formatted(alias));
        }

        log.info("Cluster '{}': connecting to remote API server {}", alias, entry.getUrl());
        Config config = new ConfigBuilder()
                .withMasterUrl(entry.getUrl())
                .withOauthToken(entry.getToken())
                .withTrustCerts(entry.isTrustCerts())
                // Sensible timeouts for remote clusters
                .withConnectionTimeout(10_000)
                .withRequestTimeout(30_000)
                .build();

        return new KubernetesClientBuilder()
                .withConfig(config)
                .build();
    }

    @PreDestroy
    public void closeClients() {
        clients.forEach((alias, client) -> {
            try {
                client.close();
                log.info("Closed KubernetesClient for cluster '{}'", alias);
            } catch (Exception e) {
                log.warn("Error closing KubernetesClient for cluster '{}': {}", alias, e.getMessage());
            }
        });
    }
}
