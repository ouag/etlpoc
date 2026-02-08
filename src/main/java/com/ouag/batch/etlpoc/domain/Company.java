package com.ouag.batch.etlpoc.domain;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.LocalDate;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class Company {
    private String name;
    private String country;
    private Long assets;
    private LocalDate date;
    private BigDecimal valuation;
}
