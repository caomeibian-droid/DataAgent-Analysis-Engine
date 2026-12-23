package com.alibaba.cloud.ai.dataagent.service.dag;

import com.alibaba.cloud.ai.dataagent.util.JsonUtil;
import java.util.Map;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DagMetricCalculatorTest {

	private static final String CURRENT = """
			{"data":[{"region":"east","sales":"100.00"},{"region":"west","sales":"100.0"},{"region":"north","sales":null}]}
			""";

	@Test
	void yoyHandlesZeroMissingAndNull() throws Exception {
		String previous = """
			{"data":[{"region":"east","sales":"50"},{"region":"west","sales":"0"},{"region":"south","sales":"20"}]}
			""";
		var rows = JsonUtil.getObjectMapper().readTree(DagMetricCalculator.calculate(DagPlanAdapter.YOY,
				Map.of("current", CURRENT, "previous", previous)));
		assertThat(rows.get(0).path("growthRate").decimalValue()).isEqualByComparingTo("1.0000");
		assertThat(rows.get(1).path("growthRate").isNull()).isTrue();
		assertThat(rows.get(1).path("reason").asText()).isEqualTo("NO_BASE");
		assertThat(rows.get(2).path("reason").asText()).isEqualTo("NO_CURRENT");
		assertThat(rows.get(3).path("region").asText()).isEqualTo("south");
	}

	@Test
	void denseRankTreatsDifferentDecimalScaleAsTie() throws Exception {
		var rows = JsonUtil.getObjectMapper().readTree(DagMetricCalculator.calculate(DagPlanAdapter.RANK,
				Map.of("current", CURRENT)));
		assertThat(rows.get(0).path("rank").asInt()).isEqualTo(1);
		assertThat(rows.get(1).path("rank").asInt()).isEqualTo(1);
		assertThat(rows.get(2).path("rank").isNull()).isTrue();
	}

	@Test
	void shareHandlesZeroDenominatorAndNull() throws Exception {
		var rows = JsonUtil.getObjectMapper().readTree(DagMetricCalculator.calculate(DagPlanAdapter.SHARE,
				Map.of("current", CURRENT)));
		assertThat(rows.get(0).path("share").decimalValue()).isEqualByComparingTo("0.5000");
		assertThat(rows.get(2).path("share").isNull()).isTrue();
		String zero = "{\"data\":[{\"region\":\"east\",\"sales\":\"0\"}]}";
		var zeroRows = JsonUtil.getObjectMapper().readTree(DagMetricCalculator.calculate(DagPlanAdapter.SHARE,
				Map.of("current", zero)));
		assertThat(zeroRows.get(0).path("share").isNull()).isTrue();
	}

	@Test
	void duplicateRegionAndBadAmountAreRejected() {
		String duplicate = "{\"data\":[{\"region\":\"east\",\"sales\":\"1\"},{\"region\":\"east\",\"sales\":\"2\"}]}";
		assertThatThrownBy(() -> DagMetricCalculator.calculate(DagPlanAdapter.RANK, Map.of("current", duplicate)))
			.hasMessageContaining("Duplicate region");
		String invalid = "{\"data\":[{\"region\":\"east\",\"sales\":\"oops\"}]}";
		assertThatThrownBy(() -> DagMetricCalculator.calculate(DagPlanAdapter.SHARE, Map.of("current", invalid)))
			.isInstanceOf(NumberFormatException.class);
	}
}
