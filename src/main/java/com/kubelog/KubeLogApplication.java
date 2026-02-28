package com.kubelog;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cache.annotation.EnableCaching;

@SpringBootApplication
@EnableCaching
public class KubeLogApplication {

    public static void main(String[] args) {
        SpringApplication.run(KubeLogApplication.class, args);
    }
}
