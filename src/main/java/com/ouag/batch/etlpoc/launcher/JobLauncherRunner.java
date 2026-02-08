package com.ouag.batch.etlpoc.launcher;

import org.springframework.batch.core.Job;
import org.springframework.batch.core.JobParametersBuilder;
import org.springframework.batch.core.launch.JobLauncher;
import org.springframework.beans.factory.annotation.Value;

//@Component
public class JobLauncherRunner //implements CommandLineRunner
{

    private final JobLauncher jobLauncher;
    private final Job job;
    private final String csvPath;

    public JobLauncherRunner(JobLauncher jobLauncher, Job job, @Value("${app.csv.path}") String csvPath) {
        this.jobLauncher = jobLauncher;
        this.job = job;
        this.csvPath = csvPath;
    }

    //@Override
    public void run(String... args) throws Exception {
        // pass timestamp to make job instance unique
        JobParametersBuilder builder = new JobParametersBuilder();
        builder.addString("file", csvPath);
        builder.addLong("timestamp", System.currentTimeMillis());
        jobLauncher.run(job, builder.toJobParameters());
    }
}

