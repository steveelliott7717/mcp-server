-- =============================================================================
-- Migration: move single-part HTML bodies from body_text to body_html
-- Date:      2026-11-26
--
-- The ingest stored the body of single-part messages in body_text regardless
-- of type, so HTML-only emails (everything send_email sends, most templated
-- mail) had raw HTML in body_text and body_html NULL. The set_email_content
-- trigger strips tags only from body_html, so `content` (used for search
-- snippets, keyword scoring and the LLM reranker) held raw HTML/CSS.
--
-- Fixed in cron_gmail_ingest.js for new mail. This moves existing rows; the
-- content trigger then rebuilds `content` from the cleaned HTML.
--
-- Only rows whose raw_payload says the message is single-part text/html are
-- touched. Rows without raw_payload (older ingests) are left as they are.
--
-- Run in the Supabase SQL editor, in order.
-- =============================================================================


-- -----------------------------------------------------------------------------
-- STEP 1: preview (how many rows, and a sample)
-- -----------------------------------------------------------------------------
SELECT count(*) AS rows_to_move
FROM gmail.all_emails
WHERE raw_payload -> 'payload' ->> 'mimeType' = 'text/html'
  AND body_html IS NULL
  AND body_text IS NOT NULL;

SELECT message_id, message_type, subject, left(content, 120) AS content_before
FROM gmail.all_emails
WHERE raw_payload -> 'payload' ->> 'mimeType' = 'text/html'
  AND body_html IS NULL
  AND body_text IS NOT NULL
ORDER BY gmail_date DESC
LIMIT 10;


-- -----------------------------------------------------------------------------
-- STEP 2: move the bodies
--
-- updated_at trigger off so rows keep their timestamps. set_email_content
-- stays ON: rebuilding `content` is the point. The rfc_message_id trigger is
-- switched off because raw_payload doesn't change.
-- -----------------------------------------------------------------------------
BEGIN;

ALTER TABLE gmail.all_emails DISABLE TRIGGER trg_all_emails_updated_at;
ALTER TABLE gmail.all_emails DISABLE TRIGGER trg_all_emails_rfc_message_id;

UPDATE gmail.all_emails
SET body_html = body_text,
    body_text = NULL
WHERE raw_payload -> 'payload' ->> 'mimeType' = 'text/html'
  AND body_html IS NULL
  AND body_text IS NOT NULL;

ALTER TABLE gmail.all_emails ENABLE TRIGGER trg_all_emails_updated_at;
ALTER TABLE gmail.all_emails ENABLE TRIGGER trg_all_emails_rfc_message_id;

COMMIT;


-- -----------------------------------------------------------------------------
-- STEP 3: checks
-- -----------------------------------------------------------------------------

-- 3a. Nothing left to move (expect 0).
SELECT count(*) AS still_misfiled
FROM gmail.all_emails
WHERE raw_payload -> 'payload' ->> 'mimeType' = 'text/html'
  AND body_html IS NULL
  AND body_text IS NOT NULL;

-- 3b. content should now read as text, not markup (expect no '<' tags / CSS).
SELECT message_id, subject, left(content, 200) AS content_after
FROM gmail.all_emails
WHERE raw_payload -> 'payload' ->> 'mimeType' = 'text/html'
ORDER BY gmail_date DESC
LIMIT 10;

-- 3c. Rows whose content still looks like markup (expect few or none).
SELECT count(*) AS content_still_has_markup
FROM gmail.all_emails
WHERE raw_payload -> 'payload' ->> 'mimeType' = 'text/html'
  AND content ~* '<(div|table|p|br|style)\b|\{[^}]*:[^}]*;[^}]*\}';


-- -----------------------------------------------------------------------------
-- ROLLBACK (rows this migration moved are exactly: single-part text/html,
-- body_text NULL, body_html set)
-- -----------------------------------------------------------------------------
-- BEGIN;
-- ALTER TABLE gmail.all_emails DISABLE TRIGGER trg_all_emails_updated_at;
-- UPDATE gmail.all_emails SET body_text = body_html, body_html = NULL
--  WHERE raw_payload -> 'payload' ->> 'mimeType' = 'text/html'
--    AND body_text IS NULL AND body_html IS NOT NULL;
-- ALTER TABLE gmail.all_emails ENABLE TRIGGER trg_all_emails_updated_at;
-- COMMIT;
