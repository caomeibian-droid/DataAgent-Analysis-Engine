package com.alibaba.cloud.ai.dataagent.service.dag;

import com.alibaba.cloud.ai.dataagent.util.JsonUtil;
import com.fasterxml.jackson.databind.JsonNode;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

/** Deterministic region metrics over SQL results shaped as region/sales columns. */
public final class DagMetricCalculator {

	private DagMetricCalculator() {
	}

	public static String calculate(String type, Map<String, String> inputs) throws Exception {
		Map<String, BigDecimal> current = values(inputs.get("current"));
		List<Map<String, Object>> result = new ArrayList<>();
		Map<String, BigDecimal> previous = DagPlanAdapter.YOY.equals(type) ? values(inputs.get("previous")) : Map.of();
		BigDecimal total = current.values().stream().filter(value -> value != null)
			.reduce(BigDecimal.ZERO, BigDecimal::add);
		List<BigDecimal> distinctSales = new ArrayList<>();
		current.values().stream().filter(value -> value != null).sorted(Comparator.reverseOrder()).forEach(value -> {
			if (distinctSales.stream().noneMatch(existing -> existing.compareTo(value) == 0)) {
				distinctSales.add(value);
			}
		});
		var regions = new LinkedHashSet<>(current.keySet());
		if (DagPlanAdapter.YOY.equals(type)) {
			regions.addAll(previous.keySet());
		}
		for (String region : regions) {
			BigDecimal sales = current.get(region);
			Map<String, Object> row = new LinkedHashMap<>();
			row.put("region", region);
			row.put("sales", sales);
			switch (type) {
				case DagPlanAdapter.YOY -> {
					BigDecimal prior = previous.get(region);
					row.put("previousSales", prior);
					row.put("growthRate", sales == null || prior == null || prior.signum() == 0 ? null
							: sales.subtract(prior).divide(prior, 4, RoundingMode.HALF_UP));
					row.put("reason", sales == null ? "NO_CURRENT" : prior == null || prior.signum() == 0
							? "NO_BASE" : "OK");
				}
				case DagPlanAdapter.RANK -> {
					Integer rank = null;
					if (sales != null) {
						for (int i = 0; i < distinctSales.size(); i++) {
							if (distinctSales.get(i).compareTo(sales) == 0) {
								rank = i + 1;
								break;
							}
						}
					}
					row.put("rank", rank);
				}
				case DagPlanAdapter.SHARE -> row.put("share", sales == null || total.signum() == 0 ? null
							: sales.divide(total, 4, RoundingMode.HALF_UP));
				default -> throw new IllegalArgumentException("Unsupported metric type: " + type);
			}
			result.add(row);
		}
		return JsonUtil.getObjectMapper().writeValueAsString(result);
	}

	private static Map<String, BigDecimal> values(String json) throws Exception {
		if (json == null) {
			throw new IllegalArgumentException("Required upstream SQL result is missing");
		}
		JsonNode root = JsonUtil.getObjectMapper().readTree(json);
		JsonNode rows = root.path("data");
		if (!rows.isArray()) {
			throw new IllegalArgumentException("SQL result must contain data array");
		}
		Map<String, BigDecimal> values = new LinkedHashMap<>();
		for (JsonNode row : rows) {
			JsonNode regionNode = row.path("region");
			if (!regionNode.isTextual() || regionNode.asText().isBlank()) {
				throw new IllegalArgumentException("SQL result is missing region");
			}
			JsonNode salesNode = row.path("sales");
			BigDecimal amount = salesNode.isMissingNode() || salesNode.isNull() ? null
					: new BigDecimal(salesNode.asText());
			if (values.containsKey(regionNode.asText())) {
				throw new IllegalArgumentException("Duplicate region in SQL result: " + regionNode.asText());
			}
			values.put(regionNode.asText(), amount);
		}
		return values;
	}
}
