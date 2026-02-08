package com.ouag.batch.etlpoc.listener;

import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.SkipListener;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.sql.Timestamp;
import java.time.LocalDateTime;
@Slf4j
@Component
public class RejectSkipListener implements SkipListener<String, Object> {

    private final JdbcTemplate jdbcTemplate;
    private static final String INSERT_REJECT_SQL =
            "INSERT INTO rejects (raw_content, error_type, error_message, timestamp) VALUES (?, ?, ?, ?)";

    @Autowired
    public RejectSkipListener(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Override
    public void onSkipInProcess(String item, Throwable t) {
        log.warn("Processing failed for item: {}. Error: {}", item, t.getMessage());
        saveReject(item, "PROCESS", t.getMessage());
    }

    @Override
    public void onSkipInWrite(Object item, Throwable t) {
        log.warn("Writing failed for item: {}. Error: {}", item, t.getMessage());
        saveReject(item.toString(), "WRITE", t.getMessage());
    }

    private void saveReject(String content, String errorType, String errorMessage) {
        try {
            jdbcTemplate.update(
                    INSERT_REJECT_SQL,
                    content,
                    errorType,
                    errorMessage,
                    Timestamp.valueOf(LocalDateTime.now())
            );
        } catch (Exception e) {
            log.error("Failed to save reject record: {}", e.getMessage(), e);
        }
    }

    @Override
    public void onSkipInRead(Throwable t) {
        log.warn("Reading failed. Error: {}", t.getMessage());
        saveReject("N/A", "READ", t.getMessage());
    }
}