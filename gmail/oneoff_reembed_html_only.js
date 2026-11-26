// One-off (2026-11-26): re-embed HTML-only emails.
//
// Before the ingest fix, single-part HTML emails were stored with their HTML in
// body_text, and embeddings for HTML bodies kept the text of <style>/<head>
// blocks. After running supabase/migrations/2026-11-26_all_emails_html_only_bodies.sql,
// these rows have body_html set and body_text NULL; this re-embeds them with
// htmlToText() so the vectors reflect the message, not its stylesheet.
//
// Usage:
//   node gmail/oneoff_reembed_html_only.js --dry-run     # count + preview, no API calls
//   node gmail/oneoff_reembed_html_only.js               # re-embed all
//   node gmail/oneoff_reembed_html_only.js --limit 20    # re-embed the first 20 only
//
// Stops on OpenAI quota exhaustion (same flag the ingest uses). Note: each
// update bumps the row's updated_at (the trigger can't be bypassed via the API).

import { callTool } from "./mcp.js";
import { embedEmail, htmlToText, parseToolResponse } from "./cron_gmail_ingest.js";

const args = process.argv.slice(2);
const DRY = args.includes("--dry-run");
const limitIdx = args.indexOf("--limit");
const LIMIT = limitIdx >= 0 ? Number(args[limitIdx + 1]) : Infinity;
const PAGE = 50;
const PAUSE_MS = 150;

const runId = "reembed-" + Date.now().toString(36);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function fetchPage(offset) {
    const res = await callTool("query_table", {
        schema: "gmail",
        table: "all_emails",
        select: ["id", "subject", "body_html"],
        where: { body_text: { is_null: true }, body_html: { not_null: true } },
        orderBy: { id: "asc" },
        limit: PAGE,
        offset,
    });
    const rows = parseToolResponse(res);
    if (!Array.isArray(rows)) throw new Error(`query_table returned no rows array: ${JSON.stringify(res).slice(0, 300)}`);
    return rows;
}

let seen = 0, embedded = 0, emptyText = 0;
const started = Date.now();

outer: for (let offset = 0; ; offset += PAGE) {
    const rows = await fetchPage(offset);
    if (rows.length === 0) break;

    for (const r of rows) {
        if (seen >= LIMIT) break outer;
        seen++;
        const text = htmlToText(r.body_html);
        if (!text) { emptyText++; continue; }

        if (DRY) {
            if (seen <= 5) console.log(`[${runId}] preview: ${(r.subject || "").slice(0, 50)} → ${text.slice(0, 120)}`);
            continue;
        }

        try {
            await embedEmail(runId, r.id, r.subject || "", { text: "", html: r.body_html });
            embedded++;
        } catch (err) {
            if (err.message === "OPENAI_QUOTA_EXCEEDED") {
                console.error(`[${runId}] ⛔ OpenAI quota exhausted after ${embedded} rows — stopping. Re-run later; it is safe to repeat.`);
                break outer;
            }
            console.error(`[${runId}] ⚠️ ${r.id}: ${err.message}`);
        }
        if (embedded % 25 === 0 && embedded > 0) console.log(`[${runId}] … ${embedded} re-embedded`);
        await sleep(PAUSE_MS);
    }
    if (rows.length < PAGE) break;
}

console.log(`[${runId}] ${DRY ? "DRY RUN — " : ""}rows seen: ${seen}, re-embedded: ${embedded}, empty after cleanup: ${emptyText}, ${((Date.now() - started) / 1000).toFixed(1)}s`);
process.exit(0);
