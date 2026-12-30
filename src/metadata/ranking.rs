use std::sync::Arc;

use serde_json::Value;

use crate::domain::{Diagnostic, ErrorCode};

use super::types::{CachedMetadata, ToolMetadata};

const EXACT_MATCH_RANK: usize = 3;
const CONTAINS_MATCH_RANK: usize = 2;
const TOKEN_MATCH_RANK: usize = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ToolScore {
    match_rank: usize,
    score: usize,
}

pub fn rank_tool_cards(
    metadata: &[Arc<CachedMetadata>],
    query: Option<&str>,
    limit: usize,
) -> Vec<Value> {
    let normalized_query = query
        .map(str::trim)
        .filter(|q| !q.is_empty())
        .map(str::to_ascii_lowercase);
    let mut scored = Vec::new();

    for cache in metadata {
        for tool in &cache.tools {
            let score = normalized_query.as_ref().map_or(
                ToolScore {
                    match_rank: 0,
                    score: 0,
                },
                |query| score_tool(tool, query),
            );
            if normalized_query.is_none() || score.score > 0 {
                scored.push((score, tool));
            }
        }
    }

    scored.sort_by(|(left_score, left), (right_score, right)| {
        right_score
            .match_rank
            .cmp(&left_score.match_rank)
            .then_with(|| right_score.score.cmp(&left_score.score))
            .then_with(|| left.server.cmp(&right.server))
            .then_with(|| left.tool.cmp(&right.tool))
    });
    scored
        .into_iter()
        .take(limit)
        .map(|(_, tool)| tool.to_card())
        .collect()
}

fn score_tool(tool: &ToolMetadata, query: &str) -> ToolScore {
    let mut score = 0;
    let mut match_rank = 0;
    score += field_score_lower(&tool.server_search_text, query, 5, &mut match_rank);
    score += field_score_lower(&tool.tool_search_text, query, 8, &mut match_rank);
    score += field_score_lower(&tool.description_search_text, query, 3, &mut match_rank);
    score += field_score_lower(&tool.input_search_text_lower, query, 1, &mut match_rank);
    ToolScore { match_rank, score }
}

fn field_score_lower(text: &str, query: &str, weight: usize, match_rank: &mut usize) -> usize {
    if text == query {
        *match_rank = (*match_rank).max(EXACT_MATCH_RANK);
        weight * 4
    } else if text.contains(query) {
        *match_rank = (*match_rank).max(CONTAINS_MATCH_RANK);
        weight * 2
    } else {
        let matched_terms = query
            .split_whitespace()
            .filter(|term| text.contains(*term))
            .count();
        if matched_terms > 0 {
            *match_rank = (*match_rank).max(TOKEN_MATCH_RANK);
        }
        matched_terms * weight
    }
}

pub fn diagnostics_for_partial_search(
    partial: bool,
    searched_servers: &[String],
    omitted_servers: &[String],
) -> Vec<Diagnostic> {
    if !partial {
        return Vec::new();
    }
    vec![Diagnostic::metadata(
        ErrorCode::MetadataUnavailable.as_str(),
        format!(
            "partial search; searched servers: {}; omitted servers: {}",
            searched_servers.join(", "),
            omitted_servers.join(", "),
        ),
    )]
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::json;

    use crate::domain::MetadataKey;
    use crate::metadata::{CachedMetadata, MetadataState, ToolMetadata};

    use super::rank_tool_cards;

    fn tool(
        server: &str,
        name: &str,
        description: &str,
        server_search_text: &str,
        tool_search_text: &str,
        description_search_text: &str,
        input_search_text_lower: &str,
    ) -> ToolMetadata {
        ToolMetadata {
            server: server.to_string(),
            tool: name.to_string(),
            description: description.to_string(),
            input: json!({"required": [], "optional": []}),
            schema_hash: Some(format!("sha256:{server}:{name}")),
            raw_schema: Some(json!({"type": "object"})),
            schema_oversized: false,
            server_search_text: server_search_text.to_string(),
            tool_search_text: tool_search_text.to_string(),
            description_search_text: description_search_text.to_string(),
            input_search_text_lower: input_search_text_lower.to_string(),
        }
    }

    fn metadata(server: &str, tools: Vec<ToolMetadata>) -> Arc<CachedMetadata> {
        Arc::new(CachedMetadata {
            key: MetadataKey::new(format!("{server}-key")),
            server: server.to_string(),
            workspace_id: "workspace".to_string(),
            fetched_at_ms: 0,
            tools,
            state: MetadataState::Fresh,
            last_error: None,
        })
    }

    #[test]
    fn exact_matches_outrank_partial_matches() {
        let results = rank_tool_cards(
            &[
                metadata(
                    "alpha",
                    vec![tool(
                        "alpha",
                        "needle",
                        "exact match",
                        "alpha",
                        "needle",
                        "",
                        "",
                    )],
                ),
                metadata(
                    "beta",
                    vec![tool(
                        "beta",
                        "needleish",
                        "contains needle in several places",
                        "beta-needle",
                        "needleish",
                        "needle in description",
                        "needle input",
                    )],
                ),
            ],
            Some("needle"),
            10,
        );

        assert_eq!(results[0]["server"], "alpha");
        assert_eq!(results[0]["tool"], "needle");
        assert_eq!(results[1]["server"], "beta");
        assert_eq!(results[1]["tool"], "needleish");
    }

    #[test]
    fn tokenized_queries_match_whitespace_separated_terms() {
        let results = rank_tool_cards(
            &[
                metadata(
                    "alpha",
                    vec![tool(
                        "alpha", "needle", "tool", "alpha", "needle", "tool", "",
                    )],
                ),
                metadata(
                    "beta",
                    vec![tool("beta", "needle", "", "beta", "needle", "", "")],
                ),
            ],
            Some("   needle   tool   "),
            10,
        );

        assert_eq!(results[0]["server"], "alpha");
        assert_eq!(results[0]["tool"], "needle");
        assert_eq!(results[1]["server"], "beta");
        assert_eq!(results[1]["tool"], "needle");
    }

    #[test]
    fn regex_metacharacters_are_matched_as_literal_text() {
        let results = rank_tool_cards(
            &[
                metadata(
                    "literal",
                    vec![tool(
                        "literal",
                        "pattern",
                        "matches literal a.*b text",
                        "literal",
                        "pattern",
                        "matches literal a.*b text",
                        "",
                    )],
                ),
                metadata(
                    "regex_like",
                    vec![tool(
                        "regex_like",
                        "pattern",
                        "matches axb if query were regex",
                        "regex_like",
                        "pattern",
                        "matches axb if query were regex",
                        "",
                    )],
                ),
            ],
            Some("a.*b"),
            10,
        );

        assert_eq!(results.len(), 1);
        assert_eq!(results[0]["server"], "literal");
    }

    #[test]
    fn alphabetical_tie_breakers_are_stable() {
        let results = rank_tool_cards(
            &[
                metadata(
                    "beta",
                    vec![tool(
                        "beta", "tool_b", "needle", "beta", "tool_b", "needle", "",
                    )],
                ),
                metadata(
                    "alpha",
                    vec![tool(
                        "alpha", "tool_z", "needle", "alpha", "tool_z", "needle", "",
                    )],
                ),
                metadata(
                    "alpha",
                    vec![tool(
                        "alpha", "tool_a", "needle", "alpha", "tool_a", "needle", "",
                    )],
                ),
            ],
            Some("needle"),
            10,
        );

        assert_eq!(results[0]["server"], "alpha");
        assert_eq!(results[0]["tool"], "tool_a");
        assert_eq!(results[1]["server"], "alpha");
        assert_eq!(results[1]["tool"], "tool_z");
        assert_eq!(results[2]["server"], "beta");
        assert_eq!(results[2]["tool"], "tool_b");
    }
}
