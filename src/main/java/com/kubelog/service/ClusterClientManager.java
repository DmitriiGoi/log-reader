package com.kubelog.service;

import io.fabric8.kubernetes.client.KubernetesClient;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.Collection;
import java.util.Map;
import java.util.Set;

/**
 * Wraps the multi-cluster KubernetesClient map and provides
 * convenient accessors for the service layer.
 */
@Slf4j
@Service
public class ClusterClientManager {

    private final Map<String, KubernetesClient> clients;

    public ClusterClientManager(Map<String, KubernetesClient> kubernetesClients) {
        this.clients = kubernetesClients;
        log.info("ClusterClientManager initialized with {} cluster(s): {}",
                clients.size(), clients.keySet());
    }

    /**
     * Get a client by cluster alias.
     *
     * @throws IllegalArgumentException if cluster alias is unknown
     */
    public KubernetesClient getClient(String clusterAlias) {
        KubernetesClient client = clients.get(clusterAlias);
        if (client == null) {
            throw new IllegalArgumentException("Unknown cluster: '%s'. Known clusters: %s"
                    .formatted(clusterAlias, clients.keySet()));
        }
        return client;
    }

    /**
     * All configured cluster aliases.
     */
    public Set<String> getClusterNames() {
        return clients.keySet();
    }

    /**
     * All configured clients.
     */
    public Collection<Map.Entry<String, KubernetesClient>> getAllClients() {
        return clients.entrySet();
    }

    /**
     * Check whether a cluster alias exists.
     */
    public boolean hasCluster(String clusterAlias) {
        return clients.containsKey(clusterAlias);
    }
}
