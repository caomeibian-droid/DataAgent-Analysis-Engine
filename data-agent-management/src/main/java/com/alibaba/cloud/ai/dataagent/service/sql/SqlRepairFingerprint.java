package com.alibaba.cloud.ai.dataagent.service.sql;

import com.alibaba.cloud.ai.dataagent.util.SqlUtil;
import com.alibaba.druid.sql.SQLUtils;
import com.alibaba.druid.sql.ast.expr.SQLMethodInvokeExpr;
import com.alibaba.druid.sql.ast.expr.SQLAggregateExpr;
import com.alibaba.druid.sql.visitor.SQLASTVisitorAdapter;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Optional;
import java.util.Locale;

/** Duplicate-repair guard only; never an authorization or semantic-equivalence decision. */
public final class SqlRepairFingerprint {

	private SqlRepairFingerprint() { }

	public static Optional<String> of(String sql, String dialect, String datasourceId, String authorizationScope) {
		var parsed = SqlUtil.parseGeneratedSql(sql, dialect);
		if (parsed.error().isPresent() || datasourceId == null || authorizationScope == null) {
			return Optional.empty();
		}
		parsed.statement().accept(new SQLASTVisitorAdapter() {
			@Override public boolean visit(SQLAggregateExpr aggregate) {
				aggregate.setMethodName(aggregate.getMethodName().toUpperCase(Locale.ROOT));
				return true;
			}
			@Override public boolean visit(SQLMethodInvokeExpr method) {
				method.setMethodName(method.getMethodName().toUpperCase(Locale.ROOT));
				return true;
			}
		});
		String canonical = SQLUtils.toSQLString(parsed.statement(), parsed.dialect()).strip();
		while (canonical.endsWith(";")) canonical = canonical.substring(0, canonical.length() - 1).stripTrailing();
		String input = parsed.dialect() + "\n" + datasourceId + "\n" + authorizationScope + "\n" + canonical;
		try {
			return Optional.of(HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
					.digest(input.getBytes(StandardCharsets.UTF_8))));
		}
		catch (Exception error) {
			throw new IllegalStateException("SQL fingerprint unavailable", error);
		}
	}
}
