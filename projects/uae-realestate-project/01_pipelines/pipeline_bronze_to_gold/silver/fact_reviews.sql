-- Databricks notebook source
-- UAE Real Estate — Silver: fact_reviews
-- Lakeflow Spark Declarative Pipelines (DLT) — SQL notation
--
-- Source  : LIVE.agent_reviews     (bronze streaming table)
-- Output  : fact_reviews           (silver streaming table)
--
-- Key feature: ai_query() calls Databricks Foundation Model API to:
--   1. Classify sentiment (positive / neutral / negative)
--   2. Detect issue categories (slow_response, misrepresentation, overpriced, poor_communication, paperwork)
--   3. Extract a brief explanation per issue
--
-- Model: databricks-meta-llama-3-3-70b-instruct
--   → Switch to databricks-gpt-oss-20b for lower cost / faster throughput
--   → Switch to databricks-claude-3-5-sonnet for highest accuracy
--
-- Data quality: rows with invalid sentiment output are DROPPED (expect_or_drop)

CREATE OR REFRESH MATERIALIZED VIEW fact_reviews (
  CONSTRAINT valid_review_id       EXPECT (review_id IS NOT NULL)              ON VIOLATION DROP ROW,
  CONSTRAINT valid_transaction_id  EXPECT (transaction_id IS NOT NULL)         ON VIOLATION DROP ROW,
  CONSTRAINT valid_agent_id        EXPECT (agent_id IS NOT NULL)               ON VIOLATION DROP ROW,
  CONSTRAINT valid_rating          EXPECT (rating BETWEEN 1 AND 5)             ON VIOLATION DROP ROW,
  CONSTRAINT valid_review_text     EXPECT (LENGTH(review_text) > 10)           ON VIOLATION DROP ROW,
  CONSTRAINT valid_sentiment       EXPECT (ai_sentiment IN ('positive','neutral','negative')) ON VIOLATION DROP ROW
)
COMMENT 'Silver: AI-enriched agent reviews with sentiment classification and UAE real estate issue detection'
TBLPROPERTIES (
  'quality'                        = 'silver',
  'pipelines.autoOptimize.managed' = 'true',
  'delta.enableChangeDataFeed'     = 'true'
)
PARTITIONED BY (review_year, emirate)
AS
SELECT
  -- ── Identity columns ────────────────────────────────────────────────────────
  review_id,
  transaction_id,
  client_id,
  agent_id,
  agency_id,

  -- ── Core review fields ──────────────────────────────────────────────────────
  rating,
  communication_score,
  knowledge_score,
  would_recommend,
  review_text,

  -- ── Temporal dimensions ─────────────────────────────────────────────────────
  CAST(review_date AS TIMESTAMP)                                   AS review_timestamp,
  CAST(review_date AS DATE)                                        AS review_date,
  YEAR(CAST(review_date AS DATE))                                  AS review_year,
  MONTH(CAST(review_date AS DATE))                                 AS review_month,
  CONCAT('Q', CEIL(MONTH(CAST(review_date AS DATE)) / 3))         AS review_quarter,
  DATE_FORMAT(CAST(review_date AS TIMESTAMP), 'EEEE')             AS day_of_week,

  -- ── Contextual fields ────────────────────────────────────────────────────────
  emirate,

  -- ── Rating tier (for quick filtering without AI) ─────────────────────────────
  CASE
    WHEN rating = 5 THEN 'excellent'
    WHEN rating = 4 THEN 'good'
    WHEN rating = 3 THEN 'average'
    WHEN rating = 2 THEN 'poor'
    ELSE 'terrible'
  END                                                              AS rating_tier,

  -- ══════════════════════════════════════════════════════════════════════════════
  -- AI QUERY — Sentiment + Issue Detection
  -- Called inline as a SQL function — Databricks executes this against the
  -- Foundation Model API endpoint automatically during pipeline execution.
  --
  -- Prompt is designed for structured JSON output so we can parse reliably.
  -- ══════════════════════════════════════════════════════════════════════════════
  ai_query(
    'databricks-meta-llama-3-3-70b-instruct',
    CONCAT(
      'You are analysing a real estate agent review from the UAE market. ',
      'Review text: "', review_text, '". ',
      'Respond ONLY with a valid JSON object in this exact format with no extra text: ',
      '{',
        '"sentiment": "<positive|neutral|negative>", ',
        '"issues_detected": {',
          '"slow_response": <true|false>, ',
          '"misrepresentation": <true|false>, ',
          '"overpriced": <true|false>, ',
          '"poor_communication": <true|false>, ',
          '"paperwork_legal": <true|false>',
        '}, ',
        '"issue_summary": "<one sentence summary of main issue, or none if positive>"',
      '}'
    )
  )                                                                AS ai_raw_response,

  -- ── Parse AI JSON response into structured columns ────────────────────────────
  -- Sentiment
  GET_JSON_OBJECT(
    ai_query(
      'databricks-meta-llama-3-3-70b-instruct',
      CONCAT(
        'You are analysing a real estate agent review from the UAE market. ',
        'Review text: "', review_text, '". ',
        'Respond ONLY with a valid JSON object: ',
        '{"sentiment":"<positive|neutral|negative>","issues_detected":{"slow_response":<true|false>,"misrepresentation":<true|false>,"overpriced":<true|false>,"poor_communication":<true|false>,"paperwork_legal":<true|false>},"issue_summary":"<string>"}'
      )
    ), '$.sentiment'
  )                                                                AS ai_sentiment,

  -- Issues detected
  CAST(GET_JSON_OBJECT(
    ai_query(
      'databricks-meta-llama-3-3-70b-instruct',
      CONCAT(
        'You are analysing a real estate agent review from the UAE market. ',
        'Review text: "', review_text, '". ',
        'Respond ONLY with a valid JSON object: ',
        '{"sentiment":"<positive|neutral|negative>","issues_detected":{"slow_response":<true|false>,"misrepresentation":<true|false>,"overpriced":<true|false>,"poor_communication":<true|false>,"paperwork_legal":<true|false>},"issue_summary":"<string>"}'
      )
    ), '$.issues_detected.slow_response'
  ) AS BOOLEAN)                                                    AS issue_slow_response,

  CAST(GET_JSON_OBJECT(
    ai_query(
      'databricks-meta-llama-3-3-70b-instruct',
      CONCAT(
        'You are analysing a real estate agent review from the UAE market. ',
        'Review text: "', review_text, '". ',
        'Respond ONLY with a valid JSON object: ',
        '{"sentiment":"<positive|neutral|negative>","issues_detected":{"slow_response":<true|false>,"misrepresentation":<true|false>,"overpriced":<true|false>,"poor_communication":<true|false>,"paperwork_legal":<true|false>},"issue_summary":"<string>"}'
      )
    ), '$.issues_detected.misrepresentation'
  ) AS BOOLEAN)                                                    AS issue_misrepresentation,

  CAST(GET_JSON_OBJECT(
    ai_query(
      'databricks-meta-llama-3-3-70b-instruct',
      CONCAT(
        'You are analysing a real estate agent review from the UAE market. ',
        'Review text: "', review_text, '". ',
        'Respond ONLY with a valid JSON object: ',
        '{"sentiment":"<positive|neutral|negative>","issues_detected":{"slow_response":<true|false>,"misrepresentation":<true|false>,"overpriced":<true|false>,"poor_communication":<true|false>,"paperwork_legal":<true|false>},"issue_summary":"<string>"}'
      )
    ), '$.issues_detected.overpriced'
  ) AS BOOLEAN)                                                    AS issue_overpriced,

  CAST(GET_JSON_OBJECT(
    ai_query(
      'databricks-meta-llama-3-3-70b-instruct',
      CONCAT(
        'You are analysing a real estate agent review from the UAE market. ',
        'Review text: "', review_text, '". ',
        'Respond ONLY with a valid JSON object: ',
        '{"sentiment":"<positive|neutral|negative>","issues_detected":{"slow_response":<true|false>,"misrepresentation":<true|false>,"overpriced":<true|false>,"poor_communication":<true|false>,"paperwork_legal":<true|false>},"issue_summary":"<string>"}'
      )
    ), '$.issues_detected.poor_communication'
  ) AS BOOLEAN)                                                    AS issue_poor_communication,

  CAST(GET_JSON_OBJECT(
    ai_query(
      'databricks-meta-llama-3-3-70b-instruct',
      CONCAT(
        'You are analysing a real estate agent review from the UAE market. ',
        'Review text: "', review_text, '". ',
        'Respond ONLY with a valid JSON object: ',
        '{"sentiment":"<positive|neutral|negative>","issues_detected":{"slow_response":<true|false>,"misrepresentation":<true|false>,"overpriced":<true|false>,"poor_communication":<true|false>,"paperwork_legal":<true|false>},"issue_summary":"<string>"}'
      )
    ), '$.issues_detected.paperwork_legal'
  ) AS BOOLEAN)                                                    AS issue_paperwork_legal,

  GET_JSON_OBJECT(
    ai_query(
      'databricks-meta-llama-3-3-70b-instruct',
      CONCAT(
        'You are analysing a real estate agent review from the UAE market. ',
        'Review text: "', review_text, '". ',
        'Respond ONLY with a valid JSON object: ',
        '{"sentiment":"<positive|neutral|negative>","issues_detected":{"slow_response":<true|false>,"misrepresentation":<true|false>,"overpriced":<true|false>,"poor_communication":<true|false>,"paperwork_legal":<true|false>},"issue_summary":"<string>"}'
      )
    ), '$.issue_summary'
  )                                                                AS ai_issue_summary

FROM ws_realestate.01_bronze.agent_reviews
-- Drop any rows where review_text is empty (can't analyse)
WHERE review_text IS NOT NULL
  AND LENGTH(TRIM(review_text)) > 10;
