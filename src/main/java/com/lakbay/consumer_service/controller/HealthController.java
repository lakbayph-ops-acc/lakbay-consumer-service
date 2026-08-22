package com.lakbay.consumer_service.controller;

import com.lakbay.consumer_service.dto.HealthResponse;
import com.lakbay.consumer_service.util.config.InfrastructureStatusLogger;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequiredArgsConstructor
public class HealthController {

    private final InfrastructureStatusLogger infrastructureStatusLogger;

    @GetMapping("/health")
    public HealthResponse health() {
        infrastructureStatusLogger.triggerProbe();
        return new HealthResponse("UP");
    }
}
