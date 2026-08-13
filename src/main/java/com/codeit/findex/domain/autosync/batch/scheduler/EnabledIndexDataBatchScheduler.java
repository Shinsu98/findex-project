package com.codeit.findex.domain.autosync.batch.scheduler;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.JobParameters;
import org.springframework.batch.core.JobParametersBuilder;
import org.springframework.batch.core.launch.JobLauncher;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@Slf4j
public class EnabledIndexDataBatchScheduler {
    private final JobLauncher jobLauncher;
    private final Job enabledIndexDataSyncJob;

    public EnabledIndexDataBatchScheduler(JobLauncher jobLauncher,
                                          @Qualifier("enabledIndexDataSyncJob") Job enabledIndexDataSyncJob) {
        this.jobLauncher = jobLauncher;
        this.enabledIndexDataSyncJob = enabledIndexDataSyncJob;
    }

    @Scheduled(fixedDelayString = "${batch.sync.enabled-index-data.fixed-delay}")
    public void run() {
        JobParameters jobParameters = new JobParametersBuilder().addLong("executedAt", System.currentTimeMillis())
                .toJobParameters();

        try {
            jobLauncher.run(enabledIndexDataSyncJob, jobParameters);
        } catch (Exception e) {
            log.error("[Batch] 지수 데이터 자동 연동 실패", e);
        }
    }
}
