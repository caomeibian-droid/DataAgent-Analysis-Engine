package com.alibaba.cloud.ai.dataagent.service.sql;

import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.sql.SQLTransientConnectionException;
import java.util.Set;

/** SQLState and vendor-code based classification. Raw database messages never enter repair prompts. */
public final class SqlFailureClassifier {

	public enum Category {
		TABLE_MISSING, COLUMN_MISSING, AMBIGUOUS_COLUMN, TYPE_MISMATCH, SYNTAX,
		GROUPING, PERMISSION, TIMEOUT, TRANSIENT_CONNECTION, UNKNOWN
	}

	public record Failure(Category category, String sqlState, int vendorCode) {

		public boolean repairable() {
			return switch (category) {
				case TABLE_MISSING, COLUMN_MISSING, AMBIGUOUS_COLUMN, TYPE_MISMATCH, SYNTAX, GROUPING -> true;
				default -> false;
			};
		}

		public boolean transientFailure() {
			return category == Category.TIMEOUT || category == Category.TRANSIENT_CONNECTION;
		}

		public String safeFeedback() {
			return switch (category) {
				case TABLE_MISSING -> "表不存在；仅核对已授权 Schema，不要猜测新表";
				case COLUMN_MISSING -> "字段不存在；仅使用已授权表中的已知字段";
				case AMBIGUOUS_COLUMN -> "字段引用不明确；为字段添加正确的表别名";
				case TYPE_MISMATCH -> "字段类型不匹配；核对授权 Schema 中的字段类型";
				case SYNTAX -> "SQL 语法错误；按当前数据库方言修复";
				case GROUPING -> "聚合或 GROUP BY 约束错误；核对分组字段";
				case PERMISSION -> "数据库拒绝访问；查询已终止";
				case TIMEOUT -> "查询超时；查询已终止";
				case TRANSIENT_CONNECTION -> "数据库连接暂时不可用；查询已终止";
				case UNKNOWN -> "数据库执行失败且无法可靠分类；查询已终止";
			};
		}
	}

	private SqlFailureClassifier() { }

	public static Failure classify(Throwable error) {
		SQLException sql = null;
		for (Throwable current = error; current != null; current = current.getCause()) {
			if (current instanceof SQLException exception) {
				sql = exception;
				break;
			}
		}
		if (sql == null) return new Failure(Category.UNKNOWN, null, 0);
		String state = sql.getSQLState();
		int code = sql.getErrorCode();
		if (sql instanceof SQLTimeoutException || "HYT00".equals(state) || "57014".equals(state)
				|| code == 3024 || code == 1317) return new Failure(Category.TIMEOUT, state, code);
		if (sql instanceof SQLTransientConnectionException || state != null && state.startsWith("08")) {
			return new Failure(Category.TRANSIENT_CONNECTION, state, code);
		}
		if ("42501".equals(state) || Set.of(1142, 1143, 1044, 1045).contains(code)) {
			return new Failure(Category.PERMISSION, state, code);
		}
		if ("42S02".equals(state) || "42P01".equals(state) || code == 1146 || code == 42102) {
			return new Failure(Category.TABLE_MISSING, state, code);
		}
		if ("42S22".equals(state) || "42703".equals(state) || code == 1054 || code == 42122) {
			return new Failure(Category.COLUMN_MISSING, state, code);
		}
		if ("42702".equals(state) || code == 1052 || code == 90059) {
			return new Failure(Category.AMBIGUOUS_COLUMN, state, code);
		}
		if ("42803".equals(state) || code == 1055 || code == 90016) {
			return new Failure(Category.GROUPING, state, code);
		}
		if (state != null && state.startsWith("22") || "42804".equals(state) || code == 1292) {
			return new Failure(Category.TYPE_MISMATCH, state, code);
		}
		if ("42000".equals(state) || "42601".equals(state) || code == 1064 || code == 42000) {
			return new Failure(Category.SYNTAX, state, code);
		}
		return new Failure(Category.UNKNOWN, state, code);
	}
}
