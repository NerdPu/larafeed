import { Effect } from 'effect';

import type { D1, D1Statement } from '../infrastructure/d1';
import { htmlToText } from '../mcp/content';
import { recordCronResult } from '../observability';

/*
 * Keeps `entry_search` in step with `entries`, from the scheduled handler.
 *
 *   entries (new, or updated_at > search_indexed_at)
 *        │  read up to BATCH_SIZE, newest ID first
 *        ▼
 *   HTML → plain text (HTMLRewriter)
 *        │
 *        ▼  one D1 batch (a transaction)
 *   delete old index rows (only when one exists) → insert new rows
 *   → stamp search_indexed_at
 *
 * Feed refreshes bump `entries.updated_at` when the title, author, or content
 * changes, so stale entries show up in the same pending query. Deleted
 * entries leave index rows behind; searches join `entries` so those never
 * appear, and each run removes a bounded number of them.
 *
 * Quota guard (2026-12-04, D1 free read limit 5M rows/day, observed 22M):
 * the indexer used to run every cron tick (every 10 minutes) with 200
 * entries of up to 100k chars each. It now runs only at :00/:30 UTC,
 * 50 entries at a time, 10k chars max, and entries published more than
 * 90 days ago are stamped as indexed without being inserted, so the old
 * backlog cannot block the queue forever.
 */

// 50 entries of truncated (10k chars) body is well inside one cron
// invocation, and keeps the FTS5 delete/insert cost bounded.
const BATCH_SIZE = 50;
// The index stores the first 10,000 characters of each article body.
// Search still covers title + lead; matches past 10k chars are lost.
const MAX_BODY_CHARS = 10_000;
const MAX_ORPHANS_PER_RUN = 100;
// D1 allows at most 100 bound parameters per statement.
const INSERT_ROWS_PER_STATEMENT = 25; // 4 parameters per row
const STAMP_ROWS_PER_STATEMENT = 50; // 2 parameters per row
const DELETE_IDS_PER_STATEMENT = 100;
// Entries older than this are stamped as indexed without being inserted.
const SEARCH_INDEX_RETENTION_MS = 90 * 24 * 60 * 60_000;
// Cron ticks (UTC minutes) on which the indexer actually runs.
// The Worker cron stays */10 so feed refresh is unaffected.
const SEARCH_INDEXER_RUN_MINUTES_UTC = new Set([0, 30]);

export const searchIndexerEnabled = (
    env: Pick<Env, 'SEARCH_INDEXER_ENABLED'>,
): boolean => env.SEARCH_INDEXER_ENABLED !== 'false';

export const searchIndexerDue = (scheduledTimeMs: number): boolean =>
    SEARCH_INDEXER_RUN_MINUTES_UTC.has(
        new Date(scheduledTimeMs).getUTCMinutes(),
    );

export const searchIndexerOrphansDue = (scheduledTimeMs: number): boolean =>
    new Date(scheduledTimeMs).getUTCMinutes() === 0;

interface PendingEntry {
    readonly id: number;
    readonly title: string;
    readonly author: string | null;
    readonly updated_at: number;
    readonly search_indexed_at: number | null;
    readonly published_at: number;
    readonly content_html: string | null;
}

const chunks = <T>(items: readonly T[], size: number): T[][] => {
    const result: T[][] = [];
    for (let index = 0; index < items.length; index += size) {
        result.push(items.slice(index, index + size));
    }
    return result;
};

const placeholders = (count: number, group: string): string =>
    Array.from({ length: count }, () => group).join(', ');

/** Builds the statements that replace the index rows for a batch. */
export const indexStatements = (
    rows: readonly {
        readonly id: number;
        readonly title: string;
        readonly author: string;
        readonly body: string;
        readonly updatedAt: number;
        // True only when this entry already has an FTS row (a re-index).
        // Never-indexed entries have nothing to delete; skipping the
        // DELETE saves one expensive FTS5 scan per 100 ids.
        readonly hadIndex: boolean;
    }[],
): D1Statement[] => [
    ...chunks(
        rows.filter((row) => row.hadIndex),
        DELETE_IDS_PER_STATEMENT,
    ).map((chunk) => ({
        sql: `DELETE FROM entry_search WHERE rowid IN (${placeholders(chunk.length, '?')})`,
        bindings: chunk.map((row) => row.id),
    })),
    ...chunks(rows, INSERT_ROWS_PER_STATEMENT).map((chunk) => ({
        sql: `INSERT INTO entry_search (rowid, title, author, body)
              VALUES ${placeholders(chunk.length, '(?, ?, ?, ?)')}`,
        bindings: chunk.flatMap((row) => [
            row.id,
            row.title,
            row.author,
            row.body,
        ]),
    })),
    // Stamp with the updated_at that was read. If a refresh changed the
    // entry meanwhile, its newer updated_at keeps it pending for next run.
    ...chunks(rows, STAMP_ROWS_PER_STATEMENT).map((chunk) => ({
        sql: `UPDATE entries SET search_indexed_at = updated_at
              WHERE (id, updated_at) IN (VALUES ${placeholders(chunk.length, '(?, ?)')})`,
        bindings: chunk.flatMap((row) => [row.id, row.updatedAt]),
    })),
];

export interface SearchIndexRun {
    readonly indexed: number;
    readonly orphansRemoved: number;
    readonly skippedOld: number;
    /** True when the run filled a whole batch, so more may be pending. */
    readonly backlog: boolean;
}

export const runSearchIndexer = (
    d1: D1,
    options: { readonly now?: number; readonly skipOrphans?: boolean } = {},
) =>
    Effect.gen(function* () {
        const now = options.now ?? Date.now();
        const cutoff = now - SEARCH_INDEX_RETENTION_MS;

        // Old pending entries can never catch up and would keep
        // backlog=true forever. Stamp up to one batch of them done.
        // No FTS row is inserted for them: they become unsearchable.
        const skipped = yield* d1.run({
            sql: `UPDATE entries SET search_indexed_at = updated_at
                  WHERE id IN (
                      SELECT id FROM entries
                      WHERE (search_indexed_at IS NULL
                          OR search_indexed_at < updated_at)
                        AND published_at < ?
                      ORDER BY id LIMIT ?
                  )`,
            bindings: [cutoff, BATCH_SIZE],
        });
        const skippedOld = skipped.meta.changes ?? 0;

        const pending = yield* d1.all<PendingEntry>({
            sql: `SELECT e.id, e.title, e.author, e.updated_at,
                    e.search_indexed_at, e.published_at,
                    substr(ec.content_html, 1, ?) AS content_html
                  FROM entries e
                  LEFT JOIN entry_contents ec ON ec.entry_id = e.id
                  WHERE e.search_indexed_at IS NULL
                     OR e.search_indexed_at < e.updated_at
                  ORDER BY e.id DESC
                  LIMIT ?`,
            // HTML is longer than its text; read enough to fill the body.
            bindings: [MAX_BODY_CHARS * 2, BATCH_SIZE],
        });

        const rows = yield* Effect.forEach(
            pending.results,
            (entry) =>
                Effect.promise(() => htmlToText(entry.content_html ?? '')).pipe(
                    Effect.map((text) => ({
                        id: entry.id,
                        title: entry.title,
                        author: entry.author ?? '',
                        body: text.slice(0, MAX_BODY_CHARS),
                        updatedAt: entry.updated_at,
                        hadIndex: entry.search_indexed_at !== null,
                    })),
                ),
            { concurrency: 8 },
        );
        if (rows.length > 0) {
            yield* d1.batch(indexStatements(rows));
        }

        // Orphan cleanup scans the whole FTS table, so it is the
        // caller's job to run it rarely (hourly, via handleSearchIndexCron).
        // runSearchIndexer itself still does it by default, so the
        // existing worker test (delete -> search row gone) keeps passing.
        let orphansRemoved = 0;
        if (!options.skipOrphans) {
            const orphans = yield* d1.run({
                sql: `DELETE FROM entry_search WHERE rowid IN (
                        SELECT s.rowid FROM entry_search s
                        LEFT JOIN entries e ON e.id = s.rowid
                        WHERE e.id IS NULL
                        LIMIT ?
                      )`,
                bindings: [MAX_ORPHANS_PER_RUN],
            });
            orphansRemoved = orphans.meta.changes ?? 0;
        }

        return {
            indexed: rows.length,
            orphansRemoved,
            skippedOld,
            backlog: pending.results.length === BATCH_SIZE,
        } satisfies SearchIndexRun;
    });

export const handleSearchIndexCron = (
    env: Pick<Env, 'SEARCH_INDEXER_ENABLED'>,
    d1: D1,
    scheduledTimeMs: number = Date.now(),
): Promise<SearchIndexRun> => {
    if (!searchIndexerEnabled(env)) {
        recordCronResult('search', {
            'app.cron.enabled': false,
            'app.search.indexed': 0,
            'app.search.orphans_removed': 0,
            'app.search.skipped_old': 0,
            'app.search.backlog': false,
        });
        return Promise.resolve({
            indexed: 0,
            orphansRemoved: 0,
            skippedOld: 0,
            backlog: false,
        });
    }
    if (!searchIndexerDue(scheduledTimeMs)) {
        recordCronResult('search', {
            'app.cron.enabled': true,
            'app.search.indexed': 0,
            'app.search.orphans_removed': 0,
            'app.search.skipped_old': 0,
            'app.search.backlog': false,
        });
        return Promise.resolve({
            indexed: 0,
            orphansRemoved: 0,
            skippedOld: 0,
            backlog: false,
        });
    }
    return Effect.runPromise(
        runSearchIndexer(d1, {
            now: scheduledTimeMs,
            skipOrphans: !searchIndexerOrphansDue(scheduledTimeMs),
        }).pipe(
            Effect.tap((run) =>
                Effect.sync(() =>
                    recordCronResult('search', {
                        'app.search.indexed': run.indexed,
                        'app.search.orphans_removed': run.orphansRemoved,
                        'app.search.skipped_old': run.skippedOld,
                        'app.search.backlog': run.backlog,
                    }),
                ),
            ),
        ),
    );
};
