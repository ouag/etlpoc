package com.ouag.batch.etlpoc.mapper;

import com.ouag.batch.etlpoc.domain.Company;
import lombok.extern.slf4j.Slf4j;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
@Slf4j
public class CsvRowMapper {
    public Company map(String line) {
        String[] tokens = line.split(",", -1);
        if (tokens.length < 5) {
            throw new IllegalArgumentException("Insufficient columns: " + line);
        }
        try {
            String name = tokens[0].trim();
            String country = tokens[1].trim();
            Long assets = Long.valueOf(tokens[2].trim());
            LocalDate date = LocalDate.parse(tokens[3].trim());
            BigDecimal valuation = new BigDecimal(tokens[4].trim());
            log.debug("Mapped line to Company: name={}, country={}, assets={}, date={}, values={}", name, country, assets, date, valuation);
            return new Company(name, country, assets, date, valuation);
        } catch (NumberFormatException | DateTimeParseException e) {
            throw new IllegalArgumentException("Parse error: " + e.getMessage() + " in line: " + line, e);
        }
    }
}
