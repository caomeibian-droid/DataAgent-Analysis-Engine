/*
 * Copyright 2024-2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 */
package com.alibaba.cloud.ai.dataagent.service.schema;

import org.springframework.ai.document.Document;

import java.util.List;

/** Optional capability for retrieval that must build its lexical corpus from authorized tables only. */
public interface AuthorizedSchemaRetrieval {

	List<Document> getAuthorizedTableDocuments(Integer datasourceId, String query, List<String> authorizedTables);
}
