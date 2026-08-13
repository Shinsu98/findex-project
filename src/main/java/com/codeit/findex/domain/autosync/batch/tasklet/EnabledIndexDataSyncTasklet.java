package com.codeit.findex.domain.autosync.batch.tasklet;

import com.codeit.findex.domain.api.ExternalApiService;
import com.codeit.findex.domain.base.entity.IndexData;
import com.codeit.findex.domain.base.entity.IndexInfo;
import com.codeit.findex.domain.base.entityEnum.SourceType;
import com.codeit.findex.domain.indexData.dto.response.IndexDataDto;
import com.codeit.findex.domain.indexData.mapper.IndexDataMapper;
import com.codeit.findex.domain.indexData.repository.IndexDataRepository;
import com.codeit.findex.domain.indexinfo.repository.IndexInfoRepository;
import com.codeit.findex.domain.intergration.dto.IndexDataSyncRequest;
import com.codeit.findex.dto.openapi.OpenApiResponseDto;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.StepContribution;
import org.springframework.batch.core.scope.context.ChunkContext;
import org.springframework.batch.core.step.tasklet.Tasklet;
import org.springframework.batch.repeat.RepeatStatus;
import org.springframework.stereotype.Component;

import java.time.LocalDate;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

@Component
@RequiredArgsConstructor
@Slf4j
public class EnabledIndexDataSyncTasklet implements Tasklet {

    private final IndexInfoRepository indexInfoRepository;
    private final IndexDataRepository indexDataRepository;
    private final ExternalApiService externalApiService;
    private final IndexDataMapper indexDataMapper;

    @Override
    public RepeatStatus execute(StepContribution contribution, ChunkContext chunkContext) {
        LocalDate today = LocalDate.now(ZoneId.of("Asia/Seoul"));

        log.info("[Batch] 지수 데이터 자동 연동 시작 - 기준일={}", today);

        // 1. 활성화된 지수 조회
        List<IndexInfo> enabledIndices =
                indexInfoRepository.findAllByEnabledTrue();

        if (enabledIndices.isEmpty()) {
            log.info("[Batch] 자동 연동 활성화 지수 없음");
            return RepeatStatus.FINISHED;
        }

        // 2. 외부 API는 Job 실행당 한 번만 호출
        OpenApiResponseDto apiResponse =
                externalApiService.fetchStockMarketIndex();

        validateApiResponse(apiResponse);

        // 3. 활성 지수별 데이터 동기화
        for (IndexInfo indexInfo : enabledIndices) {

            syncIndexData(
                    indexInfo,
                    apiResponse,
                    today
            );
        }

        return RepeatStatus.FINISHED;
    }

    private void syncIndexData(
            IndexInfo indexInfo,
            OpenApiResponseDto apiResponse,
            LocalDate targetDate
    ) {

        // 마지막으로 저장된 데이터 조회
        Optional<IndexData> latestData =
                indexDataRepository
                        .findTopByIndexInfoOrderByBaseDateDesc(
                                indexInfo
                        );

        // 동기화 시작 날짜 계산
        LocalDate fromDate =
                latestData
                        .map(data ->
                                data.getBaseDate().plusDays(1)
                        )
                        .orElse(
                                indexInfo.getBasePointInTime()
                        );

        // 이미 최신 상태
        if (fromDate.isAfter(targetDate)) {

            log.debug(
                    "[Batch] 동기화 대상 없음 - indexId={}",
                    indexInfo.getId()
            );

            return;
        }

        // 기존 IndexDataSyncRequest 생성
        IndexDataSyncRequest request =
                new IndexDataSyncRequest(
                        List.of(indexInfo.getId()),
                        fromDate,
                        targetDate
                );

        // API 응답에서 해당 지수 + 날짜만 가져오기
        List<IndexDataDto> dataDtos =
                toIndexDataDtoList(
                        apiResponse,
                        indexInfo,
                        request
                );

        if (dataDtos.isEmpty()) {
            return;
        }

        // DTO → Entity
        List<IndexData> entities =
                dataDtos.stream()
                        .map(dto ->
                                convertToEntity(
                                        dto,
                                        indexInfo
                                )
                        )
                        .filter(Objects::nonNull)
                        .toList();

        if (entities.isEmpty()) {
            return;
        }

        // DB 저장
        indexDataRepository.saveAll(entities);

        log.debug(
                "[Batch] 지수 데이터 동기화 - indexId={}, count={}",
                indexInfo.getId(),
                entities.size()
        );
    }

    private IndexData convertToEntity(
            IndexDataDto dto,
            IndexInfo indexInfo
    ) {

        try {
            IndexData entity =
                    indexDataMapper.toEntity(dto);

            entity.setIndexInfo(indexInfo);

            return entity;

        } catch (Exception e) {

            log.warn(
                    "[Batch] IndexData 변환 실패 - indexId={}",
                    indexInfo.getId(),
                    e
            );

            return null;
        }
    }

    private void validateApiResponse(
            OpenApiResponseDto response
    ) {

        if (response == null
                || response.response() == null
                || response.response().body() == null
                || response.response().body().items() == null
                || response.response()
                .body()
                .items()
                .item() == null) {

            throw new IllegalStateException(
                    "외부 API 응답이 올바르지 않습니다."
            );
        }
    }

    private List<IndexDataDto> toIndexDataDtoList(
            OpenApiResponseDto responseDto,
            IndexInfo indexInfo,
            IndexDataSyncRequest request
    ) {

        DateTimeFormatter fmt =
                DateTimeFormatter.ofPattern("yyyyMMdd");

        String idxName =
                indexInfo.getIndexName();

        Long idxId =
                indexInfo.getId();

        return responseDto
                .response()
                .body()
                .items()
                .item()
                .stream()

                // 해당 지수만
                .filter(item ->
                        idxName.equals(item.idxNm())
                )

                // 마지막 동기화 다음날 ~ 오늘
                .filter(item -> {

                    LocalDate date =
                            LocalDate.parse(
                                    item.basDt(),
                                    fmt
                            );

                    return !date.isBefore(
                            request.baseDateFrom()
                    )
                            && !date.isAfter(
                            request.baseDateTo()
                    );
                })

                .map(item -> {

                    LocalDate baseDate =
                            LocalDate.parse(
                                    item.basDt(),
                                    fmt
                            );

                    return new IndexDataDto(
                            null,
                            idxId,
                            baseDate,
                            SourceType.OPEN_API,
                            item.mkp(),
                            item.clpr(),
                            item.hipr(),
                            item.lopr(),
                            item.vs(),
                            item.fltRt(),
                            item.trqu(),
                            item.trPrc(),
                            item.lstgMrktTotAmt()
                    );
                })

                .toList();
    }
}
