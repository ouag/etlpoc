package com.ouag.batch.etlpoc.config;

import com.ouag.batch.etlpoc.listener.RejectSkipListener;
import com.ouag.batch.etlpoc.mapper.CsvRowMapper;
import com.ouag.batch.etlpoc.partition.RangePartitioner;
import com.ouag.batch.etlpoc.processor.CsvItemProcessor;
import com.ouag.batch.etlpoc.reader.RangeAwareFlatFileItemReader;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.Step;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.partition.support.Partitioner;
import org.springframework.batch.core.partition.support.TaskExecutorPartitionHandler;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.core.step.tasklet.Tasklet;
import org.springframework.batch.item.database.BeanPropertyItemSqlParameterSourceProvider;
import org.springframework.batch.item.database.JdbcBatchItemWriter;
import org.springframework.batch.repeat.RepeatStatus;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.FileSystemResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.transaction.PlatformTransactionManager;

import javax.sql.DataSource;
import java.io.File;

@Configuration
@Slf4j
public class CsvIngestJobConfig {

    private final JobRepository jobRepository;
    private final PlatformTransactionManager transactionManager;
    private final DataSource dataSource;

    public CsvIngestJobConfig(JobRepository jobRepository, PlatformTransactionManager transactionManager, DataSource dataSource) {
        this.jobRepository = jobRepository;
        this.transactionManager = transactionManager;
        this.dataSource = dataSource;
    }

    @Bean
    public Job csvIngestJob(Step headerValidationStep, Step masterStep) {
        return new JobBuilder("csvIngestJob", jobRepository)
                .start(headerValidationStep)
                .next(masterStep)
                .build();
    }

    @Bean
    public Step headerValidationStep(@Value("${app.csv.path:input.csv}") String path,
                                     @Value("${app.csv.expectedHeader}") String expectedHeader) {
        Tasklet tasklet = (contribution, chunkContext) -> {
            File f = new File(path);
            if (!f.exists()) {
                throw new RuntimeException("Input file not found: " + path);
            }
            java.io.BufferedReader br = new java.io.BufferedReader(new java.io.FileReader(f));
            String header = br.readLine();
            br.close();
            if (header == null) {
                throw new RuntimeException("Empty file");
            }
            if (!header.equals(expectedHeader)) {
                throw new RuntimeException("Header mismatch. Expected: " + expectedHeader + " but got: " + header);
            }
            chunkContext.getStepContext().getStepExecution().getJobExecution().getExecutionContext().putString("header", header);
            return RepeatStatus.FINISHED;
        };
        return new StepBuilder("headerValidationStep", jobRepository)
                .tasklet(tasklet, transactionManager)
                .build();
    }

    @Bean
    public Step masterStep(Partitioner partitioner,
                           @Qualifier("slaveStep") Step slaveStep,
                           @Value("${app.csv.grid-size}") int gridSize) throws Exception {
        TaskExecutorPartitionHandler handler = new TaskExecutorPartitionHandler();
        handler.setStep(slaveStep);
        // Use a bounded thread pool to avoid unbounded thread creation and control concurrency.
        ThreadPoolTaskExecutor taskExecutor = new ThreadPoolTaskExecutor();
        taskExecutor.setCorePoolSize(gridSize);
        taskExecutor.setMaxPoolSize(gridSize);
        taskExecutor.setQueueCapacity(0); // prefer rejecting/queuing externally rather than unbounded queue
        taskExecutor.setThreadNamePrefix("csv-part-");
        taskExecutor.initialize();
        handler.setTaskExecutor(taskExecutor);
        handler.setGridSize(gridSize); // number of partitions to create
        //handler.setThrottleLimit(10); // limit concurrent executing partitions
        return new StepBuilder("masterStep", jobRepository)
                .partitioner(slaveStep.getName(), partitioner)
                .partitionHandler(handler)
                .build();
    }

    @Bean
    public Partitioner partitioner(@Value("${app.csv.path:input.csv}") String path) {
        return new RangePartitioner(path);
    }

//    @Bean
//    public RejectSkipListener rejectSkipListener(JdbcTemplate jdbcTemplate) {
//        return new RejectSkipListener(jdbcTemplate);
//    }

    @Bean("slaveStep")
    public Step slaveStep(@Value("${app.csv.path:input.csv}") String path,
                          RejectSkipListener rejectSkipListener,
                          JdbcBatchItemWriter<com.ouag.batch.etlpoc.domain.Company> jdbcWriter,
                          RangeAwareFlatFileItemReader rangeAwareReader) {
        return new StepBuilder("slaveStep", jobRepository)
                .<String, com.ouag.batch.etlpoc.domain.Company>chunk(1000, transactionManager)
                .reader(rangeAwareReader)
                .processor(csvItemProcessor())
                .writer(jdbcWriter)
                .faultTolerant()
                .skip(Exception.class)
                .skipLimit(Integer.MAX_VALUE)
                //.listener(rejectSkipListener)
                .build();
    }

    @Bean
    @StepScope
    public RangeAwareFlatFileItemReader rangeAwareReader(
            @Value("#{stepExecutionContext[startRow]}") Long startRow,
            @Value("#{stepExecutionContext[endRow]}") Long endRow,
            @Value("${app.csv.path:input.csv}") String fileName) {
        //log.info("Creating reader for range {} - {}", startRow, endRow);
        RangeAwareFlatFileItemReader reader = new RangeAwareFlatFileItemReader(startRow, endRow);
        reader.setResource(new FileSystemResource(fileName));
        return reader;
    }

    @Bean
    @StepScope
    public CsvItemProcessor csvItemProcessor() {
        return new CsvItemProcessor(new CsvRowMapper());
    }

    @Bean
    @StepScope
    public JdbcBatchItemWriter<com.ouag.batch.etlpoc.domain.Company> jdbcWriter() {
        JdbcBatchItemWriter<com.ouag.batch.etlpoc.domain.Company> writer = new JdbcBatchItemWriter<>();
        writer.setDataSource(dataSource);
        writer.setItemSqlParameterSourceProvider(new BeanPropertyItemSqlParameterSourceProvider<>());
        writer.setSql("INSERT INTO companies (name, country, assets, date, valuation) VALUES (:name, :country, :assets, :date, :valuation)");
        return writer;
    }
}
