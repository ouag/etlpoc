package com.ouag.batch.etlpoc.reader;

import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.item.ExecutionContext;
import org.springframework.batch.item.ItemReader;
import org.springframework.batch.item.ItemStream;
import org.springframework.batch.item.ItemStreamException;
import org.springframework.core.io.Resource;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.util.concurrent.atomic.AtomicLong;

@Slf4j
public class RangeAwareFlatFileItemReader implements ItemReader<String>, ItemStream {
    private static final String CURRENT_POSITION = "current.position";
    private static final int BUFFER_SIZE = 8192 * 4; // Augmenté pour de meilleures performances

    @Setter
    private Resource resource;
    private final AtomicLong currentPosition;
    private final long startPosition;
    private final long endPosition;
    private BufferedReader reader;
    private volatile boolean initialized;

    public RangeAwareFlatFileItemReader(long startPosition, long endPosition) {
        this.startPosition = startPosition;
        this.endPosition = endPosition;
        this.currentPosition = new AtomicLong(startPosition);
    }

    @Override
    public void open(ExecutionContext executionContext) throws ItemStreamException {
        try {
            this.reader = new BufferedReader(
                    new InputStreamReader(resource.getInputStream()),
                    BUFFER_SIZE
            );

            // Skip header line (line 0) which is common to all partitions
            String headerLine = reader.readLine();
            log.debug("Skipped header: {}", headerLine);

            // Then skip to the start position for this partition
            if (startPosition > 1) {
                skipToPosition(startPosition - 1); // -1 because we already skipped the header
            }

            currentPosition.set(startPosition);
            initialized = true;
            log.debug("Reader opened at position {} until {}", startPosition, endPosition);

        } catch (IOException e) {
            throw new ItemStreamException("Failed to initialize reader", e);
        }
    }

    private void skipToPosition(long position) throws IOException {
        // Skip 'position' lines from current reader position
        for (long i = 0; i < position; i++) {
            if (reader.readLine() == null) {
                log.warn("Reached end of file before reaching target position {} at line {}", position, i);
                break;
            }
        }
    }

    private void efficientSkipToPosition(long position) throws IOException {
        if (position <= 1) return;

        // Skip header first
        reader.readLine();

        long currentLine = 1;
        char[] buffer = new char[BUFFER_SIZE];

        while (currentLine < position - 1) {
            int charsRead = reader.read(buffer, 0, BUFFER_SIZE);
            if (charsRead == -1) break;

            for (int i = 0; i < charsRead; i++) {
                if (buffer[i] == '\n') {
                    currentLine++;
                    if (currentLine >= position - 1) {
                        break;
                    }
                }
            }
        }
    }

    @Override
    public String read() throws Exception {
        if (!initialized) {
            throw new IllegalStateException("Reader must be open before reading");
        }

        if (currentPosition.get() > endPosition) {
            return null;
        }

        String line = reader.readLine();
        if (line == null) {
            return null;
        }

        long position = currentPosition.get();
        if (position % 100000 == 0) {  // Log moins fréquemment
            log.debug("Reading line at position {} : {}", position, line);
        }
        currentPosition.incrementAndGet();

        return line;
    }

    @Override
    public void update(ExecutionContext executionContext) {
        executionContext.putLong(CURRENT_POSITION, currentPosition.get());
    }

    @Override
    public void close() {
        if (reader != null) {
            try {
                reader.close();
            } catch (IOException e) {
                log.warn("Error closing reader", e);
            }
        }
        initialized = false;
    }
}