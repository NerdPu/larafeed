import { env } from 'cloudflare:workers';
import { Effect } from 'effect';
import { describe, expect, it } from 'vitest';

import { makeD1 } from '../infrastructure/d1';
import { handleSearchIndexCron, runSearchIndexer } from './indexer';
import { toFtsQuery } from './query';

const d1 = makeD1(env.DB);
const now = 1_970_000_000_000;
const FEED = 7_810_001;
const bytes = (value: number) => new Uint8Array(32).fill(value % 251 || 1);

const insertEntry = async (
    id: number,
    title: string,
    html: string,
    publishedAt: number = now,
) => {
    await Effect.runPromise(
        d1.batch([
            {
                sql: `INSERT INTO entries (
                    id, feed_id, deduplication_key, title, url, author,
                    published_at, content_status, created_at, updated_at
                ) VALUES (?, ?, ?, ?, NULL, 'Ana', ?, 'stored', ?, ?)`,
                bindings: [id, FEED, bytes(id), title, publishedAt, now, now],
            },
            {
                sql: `INSERT INTO entry_contents (
                    entry_id, content_html, content_hash,
                    encoded_size_bytes, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?)`,
                bindings: [
                    id,
                    html,
                    bytes(id + 1),
                    new TextEncoder().encode(html).byteLength,
                    now,
                    now,
                ],
            },
        ]),
    );
};

const matches = async (query: string): Promise<number[]> => {
    const result = await env.DB.prepare(
        'SELECT rowid FROM entry_search WHERE entry_search MATCH ? ORDER BY rowid',
    )
        .bind(toFtsQuery(query))
        .all<{ rowid: number }>();
    return result.results.map((row) => row.rowid);
};

const run = () => Effect.runPromise(runSearchIndexer(d1));

describe('search indexer with Workerd D1', () => {
    it('indexes new entries, reindexes changed ones, and drops deleted ones', async () => {
        await env.DB.prepare(
            `INSERT INTO feeds (id, name, feed_url, next_refresh_at, created_at, updated_at)
             VALUES (?, 'Search feed', 'https://search.example/feed.xml', ?, ?, ?)`,
        )
            .bind(FEED, now, now, now)
            .run();
        await insertEntry(
            7_820_001,
            'Volcanoes of Iceland',
            '<p>Lava <b>fields</b> near Reykjavík</p>',
        );
        await insertEntry(
            7_820_002,
            'Gardening',
            '<p>Tomatoes &amp; basil</p>',
        );

        expect(await run()).toMatchObject({ indexed: 2, backlog: false });
        // Body text comes from HTML, without markup, accents folded.
        expect(await matches('reykjavik')).toEqual([7_820_001]);
        expect(await matches('basil')).toEqual([7_820_002]);
        expect(await matches('b')).toEqual([]);
        // Nothing pending: a second run indexes nothing.
        expect(await run()).toMatchObject({ indexed: 0 });

        // A refresh that changes content bumps updated_at.
        await env.DB.batch([
            env.DB.prepare(
                `UPDATE entry_contents SET content_html = '<p>Peppers</p>',
                    encoded_size_bytes = 14 WHERE entry_id = ?`,
            ).bind(7_820_002),
            env.DB.prepare(
                'UPDATE entries SET updated_at = ? WHERE id = ?',
            ).bind(now + 1, 7_820_002),
        ]);
        expect(await run()).toMatchObject({ indexed: 1 });
        expect(await matches('basil')).toEqual([]);
        expect(await matches('peppers')).toEqual([7_820_002]);

        await env.DB.prepare('DELETE FROM entries WHERE id = ?')
            .bind(7_820_001)
            .run();
        expect(await run()).toMatchObject({ indexed: 0 });
        expect(await matches('reykjavik')).toEqual([]);
    });

    it('truncates bodies to 10k chars: words past the cut are not searchable', async () => {
        const longHtml = `<p>nearword ${'filler '.repeat(2_000)} farword</p>`;
        await insertEntry(7_830_001, 'Long article', longHtml);
        expect(await run()).toMatchObject({ indexed: 1 });
        expect(await matches('nearword')).toEqual([7_830_001]);
        expect(await matches('farword')).toEqual([]);
    });

    it('stamps entries older than 90 days as indexed without inserting them', async () => {
        // 2023-11-14, well over 90 days before the real Date.now().
        await insertEntry(
            7_830_002,
            'Ancient history',
            '<p>oldword</p>',
            1_700_000_000_000,
        );
        const result = await run();
        expect(result).toMatchObject({ indexed: 0, skippedOld: 1 });
        expect(await matches('oldword')).toEqual([]);
    });

    it('removes orphans a bounded window at a time', async () => {
        await insertEntry(7_840_001, 'Alpine lakes', '<p>alpine</p>');
        await insertEntry(7_840_002, 'Basalt columns', '<p>basalt</p>');
        await insertEntry(7_840_003, 'Coral reefs', '<p>coral</p>');
        expect(await run()).toMatchObject({ indexed: 3 });
        expect(await matches('coral')).toEqual([7_840_003]);

        await env.DB.prepare('DELETE FROM entries WHERE id = ?')
            .bind(7_840_003)
            .run();
        const runWithWindow = (scanRows: number) =>
            Effect.runPromise(
                runSearchIndexer(d1, { orphanScanRows: scanRows }),
            );
        // The orphan has the largest rowid, so the first window (the two
        // smallest rowids, left by earlier tests) cannot reach it.
        expect(await runWithWindow(2)).toMatchObject({ orphansRemoved: 0 });
        expect(await matches('coral')).toEqual([7_840_003]);
        // Later windows advance through the table and reach the orphan.
        let removed = 0;
        let runs = 0;
        while (removed === 0 && runs < 10) {
            removed = (await runWithWindow(2)).orphansRemoved;
            runs += 1;
        }
        expect(removed).toBe(1);
        expect(await matches('coral')).toEqual([]);
    });

    it('wraps the orphan sweep watermark to the start at the end of the table', async () => {
        await insertEntry(7_850_001, 'Desert dunes', '<p>dunes</p>');
        await insertEntry(7_850_002, 'Tidal pools', '<p>tidal</p>');
        expect(await run()).toMatchObject({ indexed: 2 });
        await env.DB.prepare('DELETE FROM entries WHERE id = ?')
            .bind(7_850_002)
            .run();
        await env.DB.prepare(
            `INSERT INTO search_indexer_state (key, value) VALUES (?, ?)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
        )
            .bind('orphan_rowid', 999_999_999)
            .run();

        // Past the end of the table: nothing is removed, but the watermark
        // wraps so the next run starts from the beginning again.
        expect(await run()).toMatchObject({ orphansRemoved: 0 });
        expect(await matches('tidal')).toEqual([7_850_002]);
        expect(await run()).toMatchObject({ orphansRemoved: 1 });
        expect(await matches('tidal')).toEqual([]);
    });

    it('handleSearchIndexCron honours the switch and the :00/:30 gate', async () => {
        await insertEntry(7_830_003, 'Gated article', '<p>gateword</p>');
        const atMidnight = Date.UTC(2026, 11, 4, 0, 0, 0);
        const atTenPast = Date.UTC(2026, 11, 4, 0, 10, 0);
        const atHalfPast = Date.UTC(2026, 11, 4, 0, 30, 0);

        // Disabled: no D1 indexing happens.
        expect(
            await handleSearchIndexCron(
                { SEARCH_INDEXER_ENABLED: 'false' },
                d1,
                atMidnight,
            ),
        ).toMatchObject({ indexed: 0, skippedOld: 0 });
        expect(await matches('gateword')).toEqual([]);

        // Enabled but off-gate (:10): still nothing.
        expect(
            await handleSearchIndexCron(
                { SEARCH_INDEXER_ENABLED: 'true' },
                d1,
                atTenPast,
            ),
        ).toMatchObject({ indexed: 0 });
        expect(await matches('gateword')).toEqual([]);

        // Enabled and on-gate (:30): the entry gets indexed.
        expect(
            await handleSearchIndexCron(
                { SEARCH_INDEXER_ENABLED: 'true' },
                d1,
                atHalfPast,
            ),
        ).toMatchObject({ indexed: 1 });
        expect(await matches('gateword')).toEqual([7_830_003]);
    });
});
