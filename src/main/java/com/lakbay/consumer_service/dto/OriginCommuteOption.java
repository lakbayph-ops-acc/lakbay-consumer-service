package com.lakbay.consumer_service.dto;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.math.BigDecimal;

@Getter
@Setter
@AllArgsConstructor
@NoArgsConstructor
public class OriginCommuteOption {
    private String name;
    private String location;
    private String locationType;
    private String municipality;
    private String province;
    private BigDecimal estimatedFare;
    private Integer estimatedDuration;
}
