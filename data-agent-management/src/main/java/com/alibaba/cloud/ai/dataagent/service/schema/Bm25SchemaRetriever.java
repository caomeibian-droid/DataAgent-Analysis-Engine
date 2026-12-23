/*
 * Copyright 2024-2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 */
package com.alibaba.cloud.ai.dataagent.service.schema;

import org.springframework.ai.document.Document;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Lightweight BM25 ranking for the small, already-authorized schema corpus. */
public final class Bm25SchemaRetriever {

	private static final Pattern TOKEN = Pattern.compile("[a-z0-9_]+|[\\p{IsHan}]");

	private static final double K1 = 1.2;

	private static final double B = 0.75;

	private Bm25SchemaRetriever() {
	}

	public static List<Document> rank(String query, List<Document> corpus, int topK) {
		if (query == null || query.isBlank() || corpus == null || corpus.isEmpty() || topK <= 0) {
			return List.of();
		}
		Set<String> queryTerms = new LinkedHashSet<>(tokens(query));
		List<List<String>> documentTerms = corpus.stream().map(Bm25SchemaRetriever::searchableText)
			.map(Bm25SchemaRetriever::tokens).toList();
		double averageLength = documentTerms.stream().mapToInt(List::size).average().orElse(1.0);
		Map<String, Integer> documentFrequency = new HashMap<>();
		for (List<String> terms : documentTerms) {
			new LinkedHashSet<>(terms).forEach(term -> documentFrequency.merge(term, 1, Integer::sum));
		}
		List<ScoredDocument> scores = new ArrayList<>();
		for (int i = 0; i < corpus.size(); i++) {
			List<String> terms = documentTerms.get(i);
			Map<String, Long> frequency = new HashMap<>();
			terms.forEach(term -> frequency.merge(term, 1L, Long::sum));
			double score = 0.0;
			for (String term : queryTerms) {
				long tf = frequency.getOrDefault(term, 0L);
				if (tf == 0) {
					continue;
				}
				double idf = Math.log(1.0 + (corpus.size() - documentFrequency.getOrDefault(term, 0) + 0.5)
						/ (documentFrequency.getOrDefault(term, 0) + 0.5));
				double normalization = tf + K1 * (1.0 - B + B * terms.size() / averageLength);
				score += idf * tf * (K1 + 1.0) / normalization;
			}
			if (score > 0.0) {
				scores.add(new ScoredDocument(corpus.get(i), score));
			}
		}
		return scores.stream().sorted(Comparator.comparingDouble(ScoredDocument::score).reversed()
				.thenComparing(item -> item.document().getId())).limit(topK).map(ScoredDocument::document).toList();
	}

	private static String searchableText(Document document) {
		Object name = document.getMetadata().get("name");
		Object description = document.getMetadata().get("description");
		return String.join(" ", name == null ? "" : name.toString(), description == null ? "" : description.toString(),
				document.getText() == null ? "" : document.getText());
	}

	private static List<String> tokens(String text) {
		List<String> terms = new ArrayList<>();
		Matcher matcher = TOKEN.matcher(text.toLowerCase(Locale.ROOT));
		while (matcher.find()) {
			terms.add(matcher.group());
		}
		return terms;
	}

	private record ScoredDocument(Document document, double score) {
	}
}
