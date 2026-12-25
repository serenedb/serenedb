import type { SereneSearchConfig } from "@serenedb/docs-search-core";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { readEnv } from "../src/config";
import { DbContext, setDbContext } from "../src/database";
import { SchemaRepository } from "../src/repositories/schema";

const config = {} as SereneSearchConfig;
const table = `schema_test_${process.pid}`;

describe.skipIf(process.env.SERENEDB_TEST !== "1")("schema on a running SereneDB", () => {
    let ctx: DbContext;

    beforeAll(() => {
        ctx = new DbContext(readEnv(), { table, hybrid: false });
        setDbContext(ctx);
    });

    afterAll(async () => {
        for (const name of [ctx.table, ctx.metaTable, ctx.queriesTable, ctx.clicksTable, ctx.objectsTable]) {
            await ctx.pool.query(`DROP TABLE IF EXISTS ${name}`);
        }
        for (const name of [ctx.dict, ctx.exactDict, ctx.ngramDict]) {
            await ctx.pool.query(`DROP TEXT SEARCH DICTIONARY IF EXISTS ${name}`);
        }
        setDbContext(null);
        await ctx.pool.end();
    });

    it("creates the table with top-k pruning, and its index", async () => {
        expect(await SchemaRepository.ensureSchema(config)).toEqual({ rebuilt: true });
        const options = await ctx.pool.query("SELECT reloptions FROM pg_class WHERE relname = $1", [table]);
        expect(options.rows[0].reloptions).toContain("optimize_top_k=bm25(1.2, 0.4)");
        const index = await ctx.pool.query("SELECT 1 FROM pg_class WHERE relname = $1", [ctx.index]);
        expect(index.rowCount).toBe(1);
    });

    it("keeps the schema while its signature is the same", async () => {
        expect(await SchemaRepository.ensureSchema(config)).toEqual({ rebuilt: false });
    });
});
