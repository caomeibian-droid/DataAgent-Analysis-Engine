package com.alibaba.cloud.ai.dataagent.service.sql;

import com.alibaba.cloud.ai.dataagent.dto.schema.SchemaDTO;
import com.alibaba.cloud.ai.dataagent.entity.AgentDatasource;
import com.alibaba.cloud.ai.dataagent.service.datasource.AgentDatasourceService;
import com.alibaba.cloud.ai.dataagent.service.schema.SchemaGraphExpander;
import com.alibaba.cloud.ai.dataagent.service.schema.SchemaService;
import com.alibaba.cloud.ai.dataagent.util.StateUtil;
import com.alibaba.cloud.ai.dataagent.util.SqlUtil;
import com.alibaba.druid.sql.SQLUtils;
import com.alibaba.druid.sql.visitor.SchemaStatVisitor;
import com.alibaba.cloud.ai.graph.OverAllState;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.ai.document.Document;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import static com.alibaba.cloud.ai.dataagent.constant.Constant.*;

/** Adds authorized schema context only when a database error exposes missing candidate metadata. */
@Service
@RequiredArgsConstructor
@Slf4j
public class SqlFeedbackSchemaEnricher {

	private final SchemaService schemaService;
	private final AgentDatasourceService agentDatasourceService;

	@org.springframework.beans.factory.annotation.Autowired(required = false)
	private AgentColumnPolicyService columnPolicyService;

	@Value("${spring.ai.alibaba.data-agent.vector-store.schema-graph-max-estimated-characters:12000}")
	private int maxCharacters = 12000;

	@Value("${spring.ai.alibaba.data-agent.vector-store.enable-schema-graph:false}")
	private boolean enableSchemaGraph;

	@Value("${spring.ai.alibaba.data-agent.vector-store.schema-graph-max-hops:5}")
	private int graphMaxHops = 5;

	@Value("${spring.ai.alibaba.data-agent.vector-store.schema-graph-max-paths:4}")
	private int graphMaxPaths = 4;

	@Value("${spring.ai.alibaba.data-agent.vector-store.schema-graph-max-explored:200}")
	private int graphMaxExplored = 200;

	@Value("${spring.ai.alibaba.data-agent.vector-store.schema-graph-max-added-tables:5}")
	private int graphMaxAddedTables = 5;

	public Optional<SchemaDTO> enrich(OverAllState state) {
		String category = StateUtil.getStringValue(state, SQL_REPAIR_LAST_CATEGORY, "");
		if (!"TABLE_MISSING".equals(category) && !"COLUMN_MISSING".equals(category)) {
			return Optional.empty();
		}
		try {
			String agentId = StateUtil.getStringValue(state, AGENT_ID, "");
			if (agentId.isBlank()) return Optional.empty();
			AgentDatasource active = agentDatasourceService.getCurrentAgentDatasource(Long.valueOf(agentId));
			if (active == null || active.getDatasourceId() == null || active.getSelectTables() == null
					|| active.getSelectTables().isEmpty()) return Optional.empty();
			Set<String> allowed = active.getSelectTables().stream().map(SqlFeedbackSchemaEnricher::normalize)
					.filter(name -> !name.isBlank()).collect(Collectors.toUnmodifiableSet());
			if (allowed.isEmpty()) return Optional.empty();
			var columnScope = columnPolicyService == null ? ColumnAccessScope.disabled() : columnPolicyService.scope(active);
			List<Document> corpus = columnScope.filterTables(filterTables(schemaService.getTableDocuments(active.getDatasourceId(),
					new ArrayList<>(allowed)), allowed));
			if ("TABLE_MISSING".equals(category) && !referencedTablesKnown(state, corpus)) return Optional.empty();
			List<Document> candidates = columnScope.filterTables(filterTables(StateUtil.getDocumentList(state, TABLE_DOCUMENTS_FOR_SCHEMA_OUTPUT), allowed));
			Set<String> candidateNames = candidates.stream().map(SqlFeedbackSchemaEnricher::tableName).collect(Collectors.toSet());
			List<Document> candidateColumns = columnScope.filterColumns(
					StateUtil.getDocumentList(state, COLUMN_DOCUMENTS__FOR_SCHEMA_OUTPUT));
			List<Document> completeCandidateColumns = columnScope.filterColumns(schemaService.getColumnDocumentsByTableName(
					active.getDatasourceId(), new ArrayList<>(candidateNames)).stream()
					.filter(doc -> allowed.contains(columnTableName(doc))).toList());
			boolean missingColumnContext = "COLUMN_MISSING".equals(category)
					&& referencedMissingColumnsKnown(state, completeCandidateColumns, candidateColumns);
			boolean missingTableContext = corpus.stream().anyMatch(doc -> !candidateNames.contains(tableName(doc)));
			if (!missingTableContext && !missingColumnContext) return Optional.empty();
			String query = StateUtil.getCanonicalQuery(state);
			if (query == null || query.isBlank()) return Optional.empty();
			List<Document> recalled = missingTableContext
					? columnScope.filterTables(filterTables(schemaService.getTableDocumentsByDatasource(active.getDatasourceId(), query), allowed))
					: List.of();
			Map<String, Document> merged = new LinkedHashMap<>();
			candidates.forEach(doc -> merged.putIfAbsent(tableName(doc), doc));
			recalled.forEach(doc -> merged.putIfAbsent(tableName(doc), doc));
			if (merged.size() == candidates.size() && !missingColumnContext) return Optional.empty();
			if (enableSchemaGraph && merged.size() > 1) {
				var expanded = SchemaGraphExpander.expand(corpus, new ArrayList<>(merged.values()), allowed,
						new SchemaGraphExpander.Limits(graphMaxHops, graphMaxPaths, graphMaxExplored,
								graphMaxAddedTables, maxCharacters));
				if ("EXPANDED".equals(expanded.reason()) || "AMBIGUOUS_PATH".equals(expanded.reason())) {
					merged.clear();
					expanded.tables().forEach(doc -> merged.putIfAbsent(tableName(doc), doc));
				}
			}
			List<Document> columns = columnScope.filterColumns(schemaService.getColumnDocumentsByTableName(active.getDatasourceId(),
					new ArrayList<>(merged.keySet())).stream().filter(doc -> allowed.contains(columnTableName(doc))).toList());
			int characters = merged.values().stream().mapToInt(doc -> doc.getText().length()).sum()
					+ columns.stream().mapToInt(doc -> doc.getText().length()).sum();
			if (characters > maxCharacters) return Optional.empty();
			SchemaDTO schema = new SchemaDTO();
			schemaService.buildSchemaFromDocuments(agentId, columns, new ArrayList<>(merged.values()), schema);
			return Optional.of(columnScope.filterSchema(schema));
		}
		catch (RuntimeException error) {
			if (error instanceof SecurityException) throw error;
			log.warn("Authorized SQL feedback schema enrichment failed", error);
			return Optional.empty();
		}
	}

	private static List<Document> filterTables(List<Document> documents, Set<String> allowed) {
		return documents == null ? List.of() : documents.stream()
				.filter(doc -> allowed.contains(tableName(doc))).toList();
	}

	private static String tableName(Document doc) {
		return normalize(String.valueOf(doc.getMetadata().getOrDefault("name", "")));
	}

	private static String columnTableName(Document doc) {
		return normalize(String.valueOf(doc.getMetadata().getOrDefault("tableName",
				doc.getMetadata().getOrDefault("table_name", ""))));
	}

	private static String normalize(String name) {
		return name.replace("`", "").replace("\"", "").trim().toLowerCase(Locale.ROOT);
	}

	private static boolean referencedTablesKnown(OverAllState state, List<Document> corpus) {
		var parsed = SqlUtil.parseGeneratedSql(StateUtil.getStringValue(state, SQL_GENERATE_OUTPUT, ""),
				StateUtil.getStringValue(state, DB_DIALECT_TYPE, ""));
		if (parsed.error().isPresent()) return false;
		SchemaStatVisitor visitor = SQLUtils.createSchemaStatVisitor(parsed.dialect());
		parsed.statement().accept(visitor);
		Set<String> known = corpus.stream().map(SqlFeedbackSchemaEnricher::tableName).collect(Collectors.toSet());
		return !visitor.getTables().isEmpty() && visitor.getTables().keySet().stream()
				.map(table -> normalize(table.getName()))
				.map(name -> name.substring(name.lastIndexOf('.') + 1))
				.allMatch(known::contains);
	}

	private static boolean referencedMissingColumnsKnown(OverAllState state, List<Document> complete,
			List<Document> candidates) {
		var parsed = SqlUtil.parseGeneratedSql(StateUtil.getStringValue(state, SQL_GENERATE_OUTPUT, ""),
				StateUtil.getStringValue(state, DB_DIALECT_TYPE, ""));
		if (parsed.error().isPresent()) return false;
		SchemaStatVisitor visitor = SQLUtils.createSchemaStatVisitor(parsed.dialect());
		parsed.statement().accept(visitor);
		Set<String> candidateNames = candidates.stream().map(SqlFeedbackSchemaEnricher::columnName)
				.collect(Collectors.toSet());
		Set<String> missingKnownNames = complete.stream().map(SqlFeedbackSchemaEnricher::columnName)
				.filter(name -> !candidateNames.contains(name)).collect(Collectors.toSet());
		return visitor.getColumns().stream().map(column -> normalize(column.getName()))
				.anyMatch(missingKnownNames::contains);
	}

	private static String columnName(Document doc) {
		return normalize(String.valueOf(doc.getMetadata().getOrDefault("name", "")));
	}
}
