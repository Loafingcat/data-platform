package com.platform.collector.contract;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * contracts/schema/{metrics,assets}.json을 읽어 데이터 계약을 메모리에 올린다.
 *
 * 이 JSON 파일은 Python contracts 패키지와 공유하는 유일한 원본(single source of truth)이다
 * (ADR-0005). Gradle의 copyContractSchema 태스크가 빌드 시점에 contracts/src/contracts/schema/
 * 에서 이 클래스패스 위치로 복사해온다 — 둘 중 하나만 고치면 드리프트가 생기므로, 계약을 바꿀 때는
 * 항상 그 JSON 원본을 고친다.
 */
@Component
public class ContractRegistry {

    private final Map<String, MetricSpec> metrics;
    private final List<Asset> assets;

    public ContractRegistry() {
        ObjectMapper mapper = new ObjectMapper()
                .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
        try (InputStream metricsIn = openClasspathResource("contracts/metrics.json");
             InputStream assetsIn = openClasspathResource("contracts/assets.json")) {
            Map<String, RawMetricSpec> rawMetrics =
                    mapper.readValue(metricsIn, new TypeReference<Map<String, RawMetricSpec>>() {});
            this.metrics = rawMetrics.entrySet().stream().collect(Collectors.toMap(
                    Map.Entry::getKey,
                    e -> new MetricSpec(
                            e.getKey(),
                            e.getValue().unit(),
                            e.getValue().scale(),
                            e.getValue().valueRange()[0],
                            e.getValue().valueRange()[1])));

            List<RawAsset> rawAssets =
                    mapper.readValue(assetsIn, new TypeReference<List<RawAsset>>() {});
            this.assets = rawAssets.stream()
                    .map(a -> new Asset(a.assetId(), a.assetType(), a.unitId(), a.metrics()))
                    .toList();
        } catch (IOException e) {
            throw new IllegalStateException("failed to load data contract schema", e);
        }
    }

    private static InputStream openClasspathResource(String path) {
        InputStream in = ContractRegistry.class.getClassLoader().getResourceAsStream(path);
        if (in == null) {
            throw new IllegalStateException(
                    "contract schema resource not found on classpath: " + path
                            + " — did the Gradle copyContractSchema task run?");
        }
        return in;
    }

    public MetricSpec metric(String name) {
        return metrics.get(name);
    }

    public List<Asset> assets() {
        return assets;
    }

    private record RawMetricSpec(String unit, int scale, double[] valueRange) {
    }

    private record RawAsset(String assetId, String assetType, int unitId, List<String> metrics) {
    }
}
