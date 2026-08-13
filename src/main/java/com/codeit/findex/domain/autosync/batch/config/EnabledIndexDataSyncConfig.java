package com.codeit.findex.domain.autosync.batch.config;

import com.codeit.findex.domain.autosync.batch.tasklet.EnabledIndexDataSyncTasklet;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.Step;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.transaction.PlatformTransactionManager;

@Configuration
public class EnabledIndexDataSyncConfig {

    @Bean
    public Step enabledIndexDataSyncStep(
            JobRepository jobRepository,
            PlatformTransactionManager transactionManager,
            EnabledIndexDataSyncTasklet tasklet
    ) {

        return new StepBuilder(
                "enabledIndexDataSyncStep",
                jobRepository
        )
                .tasklet(
                        tasklet,
                        transactionManager
                )
                .build();
    }

    @Bean
    public Job enabledIndexDataSyncJob(
            JobRepository jobRepository,
            @Qualifier("enabledIndexDataSyncStep")
            Step enabledIndexDataSyncStep
    ) {

        return new JobBuilder(
                "enabledIndexDataSyncJob",
                jobRepository
        )
                .start(enabledIndexDataSyncStep)
                .build();
    }
}
