package com.ouag.batch.etlpoc.partition;

import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.partition.support.Partitioner;
import org.springframework.batch.item.ExecutionContext;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.Map;

@Slf4j
public class RangePartitioner implements Partitioner {

    private final String path;

    public RangePartitioner(String path) {
        this.path = path;
    }

    @Override
    public Map<String, ExecutionContext> partition(int gridSize) {
        Map<String, ExecutionContext> partitionMap = new HashMap<>();

        try {
            // Count total lines in the file, excluding header
            long totalLines = Files.lines(Paths.get(path)).count() - 1; // Subtract 1 for header
            log.info("Total lines in file (excluding header): {}", totalLines);

            // Calculate lines per partition (rounded up to ensure all lines are covered)
            if (gridSize <= 0) {
                throw new IllegalArgumentException("Grid size must be greater than 0");
            }

            long linesPerPartition = (long) Math.ceil((double) totalLines / gridSize);

            long startRow = 1; // Start from 1 to skip header
            long endRow;

            // Create 10 partitions
            for (int i = 1; i <= gridSize; i++) {
                ExecutionContext context = new ExecutionContext();

                // Calculate end row for current partition
                endRow = Math.min((startRow + linesPerPartition - 1), totalLines);

                context.putLong("startRow", startRow);
                context.putLong("endRow", endRow);
                context.putString("fileName", path);

                log.info("Partition {} : startRow {} to endRow {}", i, startRow, endRow);

                partitionMap.put("partition" + i, context);

                if (endRow >= totalLines) {
                    break; // Stop creating partitions if we've covered all lines
                }

                // Update startRow for next partition
                startRow = endRow + 1;
            }

        } catch (IOException e) {
            log.error("Error while partitioning file", e);
            throw new RuntimeException("Failed to partition file: " + path, e);
        }

        return partitionMap;
    }
}

