package com.ouag.batch.etlpoc.processor;

import com.ouag.batch.etlpoc.domain.Company;
import com.ouag.batch.etlpoc.mapper.CsvRowMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.item.ItemProcessor;

@Slf4j
public class CsvItemProcessor implements ItemProcessor<String, Company> {

    private final CsvRowMapper mapper;

    public CsvItemProcessor(CsvRowMapper mapper) {
        this.mapper = mapper;
    }

    @Override
    public Company process(String item) {
        log.debug("Processing item: {}", item);
        return mapper.map(item);
    }
}
