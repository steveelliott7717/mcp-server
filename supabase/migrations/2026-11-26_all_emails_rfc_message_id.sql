-- =============================================================================
-- Migration: gmail.all_emails.rfc_message_id
-- Date:      2026-11-26
--
-- message_id holds Gmail's internal ID (e.g. 1a217f863d2820ad); in_reply_to
-- and reference_ids hold RFC 5322 Message-IDs. The two never match, so reply
-- rows can't be joined to their parents. This adds the row's own RFC
-- Message-ID (no angle brackets), filled from raw_payload by a trigger.
--
-- Run in the Supabase SQL editor, in four steps, in order.
-- =============================================================================


-- -----------------------------------------------------------------------------
-- STEP 1: column, function, trigger  (instant: nullable column, no rewrite)
-- -----------------------------------------------------------------------------
BEGIN;

ALTER TABLE gmail.all_emails ADD COLUMN IF NOT EXISTS rfc_message_id text;

COMMENT ON COLUMN gmail.all_emails.rfc_message_id IS
  'RFC 5322 Message-ID header of this email, without angle brackets. Set by trigger from raw_payload. Join target for in_reply_to / reference_ids.';

CREATE OR REPLACE FUNCTION gmail.set_rfc_message_id()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  -- Header name casing varies (Message-ID / Message-Id), hence the case-insensitive match.
  IF NEW.raw_payload IS NOT NULL THEN
    NEW.rfc_message_id := NULLIF(btrim(
      jsonb_path_query_first(
        NEW.raw_payload,
        '$.payload.headers[*] ? (@.name like_regex "^message-id$" flag "i").value'
      ) #>> '{}',
      '<> '), '');
  END IF;
  RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS trg_all_emails_rfc_message_id ON gmail.all_emails;
CREATE TRIGGER trg_all_emails_rfc_message_id
  BEFORE INSERT OR UPDATE ON gmail.all_emails
  FOR EACH ROW EXECUTE FUNCTION gmail.set_rfc_message_id();

COMMIT;


-- -----------------------------------------------------------------------------
-- STEP 2: backfill existing rows
--
-- The updated_at and content triggers are switched off for the duration so the
-- backfill doesn't stamp every row as "updated now" or re-run the content
-- cleanup (content doesn't change). The new trigger is also off; the UPDATE
-- sets the value directly with the same expression.
-- -----------------------------------------------------------------------------
BEGIN;

ALTER TABLE gmail.all_emails DISABLE TRIGGER trg_all_emails_updated_at;
ALTER TABLE gmail.all_emails DISABLE TRIGGER set_email_content;
ALTER TABLE gmail.all_emails DISABLE TRIGGER trg_all_emails_rfc_message_id;

UPDATE gmail.all_emails
SET rfc_message_id = NULLIF(btrim(
      jsonb_path_query_first(
        raw_payload,
        '$.payload.headers[*] ? (@.name like_regex "^message-id$" flag "i").value'
      ) #>> '{}',
      '<> '), '')
WHERE rfc_message_id IS NULL
  AND raw_payload IS NOT NULL;

ALTER TABLE gmail.all_emails ENABLE TRIGGER trg_all_emails_updated_at;
ALTER TABLE gmail.all_emails ENABLE TRIGGER set_email_content;
ALTER TABLE gmail.all_emails ENABLE TRIGGER trg_all_emails_rfc_message_id;

COMMIT;


-- -----------------------------------------------------------------------------
-- STEP 3: index  (run on its own; CONCURRENTLY can't run inside a transaction)
-- -----------------------------------------------------------------------------
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_all_emails_rfc_message_id
  ON gmail.all_emails USING btree (rfc_message_id);


-- -----------------------------------------------------------------------------
-- STEP 4: checks
-- -----------------------------------------------------------------------------

-- 4a. Coverage: rows_missing should be ~0 (only rows with no raw_payload / no header).
SELECT count(*)                                              AS total,
       count(rfc_message_id)                                 AS filled,
       count(*) FILTER (WHERE rfc_message_id IS NULL
                          AND raw_payload IS NOT NULL)       AS rows_missing,
       count(*) FILTER (WHERE rfc_message_id LIKE '<%'
                           OR rfc_message_id LIKE '%>')      AS bracket_leftovers
FROM gmail.all_emails;

-- 4b. Known values from the 2026-11-26 threading test (thread 1a217f3586a575d5):
--     the "V" reply should be CAG-KXJ0dPYnGkaKfLjkEx7YCAr69YojCGoim8hz7P-x1upHe1Q@mail.gmail.com
SELECT message_id, message_type, subject, rfc_message_id, in_reply_to
FROM gmail.all_emails
WHERE thread_id = '1a217f3586a575d5'
ORDER BY gmail_date;

-- 4c. The join this enables: replies matched to their parent row.
SELECT r.gmail_date, r.from_email, r.subject,
       p.message_id AS parent_gmail_id, p.subject AS parent_subject
FROM gmail.all_emails r
JOIN gmail.all_emails p ON p.rfc_message_id = r.in_reply_to
ORDER BY r.gmail_date DESC
LIMIT 20;

-- 4d. Duplicates are expected only for a sent message and its own draft copy;
--     anything else is worth a look.
SELECT rfc_message_id, count(*), array_agg(DISTINCT message_type)
FROM gmail.all_emails
WHERE rfc_message_id IS NOT NULL
GROUP BY rfc_message_id
HAVING count(*) > 1
ORDER BY count(*) DESC
LIMIT 20;


-- -----------------------------------------------------------------------------
-- ROLLBACK (if needed)
-- -----------------------------------------------------------------------------
-- DROP INDEX CONCURRENTLY IF EXISTS gmail.idx_all_emails_rfc_message_id;
-- DROP TRIGGER IF EXISTS trg_all_emails_rfc_message_id ON gmail.all_emails;
-- DROP FUNCTION IF EXISTS gmail.set_rfc_message_id();
-- ALTER TABLE gmail.all_emails DROP COLUMN IF EXISTS rfc_message_id;
