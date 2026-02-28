package com.kubelog.controller;

import com.kubelog.service.ClusterClientManager;
import com.kubelog.service.PodDiscoveryService;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;

import java.util.List;

/**
 * Serves the main Thymeleaf page.
 */
@Controller
@RequiredArgsConstructor
public class IndexController {

    private final ClusterClientManager clientManager;
    private final PodDiscoveryService podDiscoveryService;

    /**
     * Auto-detected from the Kubernetes downward API (KUBERNETES_NAMESPACE env var).
     * Falls back to "default" when running outside of a cluster.
     */
    @Value("${KUBERNETES_NAMESPACE:default}")
    private String currentNamespace;

    @GetMapping("/")
    public String index(Model model) {
        List<String> clusters = List.copyOf(clientManager.getClusterNames());
        model.addAttribute("clusters", clusters);
        model.addAttribute("defaultCluster", clusters.isEmpty() ? "" : clusters.getFirst());
        model.addAttribute("defaultNamespace", currentNamespace);
        return "index";
    }
}
