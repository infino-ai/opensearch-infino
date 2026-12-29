/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import com.sun.jna.Library;
import com.sun.jna.Pointer;

/** JNA mapping of the infino-capi C ABI (libinfino_capi.so / .dylib). */
public interface InfinoLib extends Library {
    Pointer infino_open(String uri);

    /**
     * Open {@code uri} with the bearer key of a hosted URI (null for none) and
     * the directory the engine caches the node's own storage in (null for
     * none; a hosted URI takes none). A hosted connection is used once before
     * it is handed back, so a refused key fails here; null then, with the
     * reason in {@link #infino_open_error()}.
     */
    Pointer infino_open_with(String uri, String apiKey, String cacheDir);

    /** Why the last open on this thread returned null, as {@code {"error", "status"?}}; null when it did not fail. */
    Pointer infino_open_error();

    /** Whether the connection forwards to the hosted service (1) or runs the engine over storage of its own (0). */
    int infino_hosted(Pointer h);

    /**
     * Check once that the node can use the connection's own storage: for
     * local storage, write a small file in the root and delete it; then list
     * the tables. "" when both work, else {@code {"error", "permanent"}},
     * where {@code permanent} says the failure will not pass on its own.
     */
    Pointer infino_check_storage(Pointer h);

    /**
     * Ask the hosted service for a trial account, made without a key: the
     * service's response ({@code api_key}, {@code database}, {@code credit_cents},
     * {@code console_url}) or {@code {"error", "status"}}.
     */
    Pointer infino_trial(String baseUrl, String database);

    /**
     * One call of the hosted service's API, for the plugin's mirror of it:
     * {@code method} to {@code /v1/<op>/<database>} of the service at
     * {@code uri}, with {@code query} (a JSON object, or null) and
     * {@code body} (JSON, or null), under {@code key} (null: the key in
     * {@code INFINO_API_KEY}). Answers {@code {"status", "body"}} for any
     * answer the service gave, or an error with its status.
     */
    Pointer infino_hosted_call(String uri, String key, String method, String op, String query, String body, long timeoutSecs);

    void infino_close(Pointer h);

    Pointer infino_ensure_table(Pointer h, String name, String mappingJson);

    Pointer infino_attach_table(Pointer h, String name, String mappingJson);

    /** Whether an index could be attached to the table: {@code {"refused": null | "<why>"}}, or {@code {"error"}} when the table could not be read. */
    Pointer infino_attach_check(Pointer h, String name, String mappingJson);

    Pointer infino_columns(Pointer h, String name);

    /**
     * The reason one document would be refused by the declared columns, or an empty string; {@code ignored} holds
     * the paths of the fields left out of it, separated by newlines (null for none).
     */
    Pointer infino_check_doc(Pointer h, String name, String source, String ignored);

    /**
     * {@link #infino_check_doc}, and also whether the engine could never write the document alone within the node's
     * memory budget. Only for a client's write before it is acknowledged.
     */
    Pointer infino_check_doc_fits(Pointer h, String name, String source, String ignored);

    Pointer infino_index_batch(Pointer h, String name, String[] osids, String[] sources, int count);

    /** One buffer of ids and sources with their end offsets: three native arrays instead of one allocation per string. */
    Pointer infino_index_batch_buf(Pointer h, String name, byte[] buf, long bufLen, int[] idEnds, int[] srcEnds, int count);

    /**
     * Parse and convert a batch ahead of its append; null when it could not be, with the reason in
     * {@link #infino_prepare_error()}. With {@code igEnds}, each row's source is followed by the paths of its
     * fields left out of the row, separated by newlines and ending at {@code igEnds} (null for none).
     */
    Pointer infino_prepare_batch(Pointer h, String name, byte[] buf, long bufLen, int[] idEnds, int[] srcEnds, int[] igEnds, int count);

    /**
     * {@link #infino_prepare_batch} with each row's routing value after its source (empty for none), ending
     * at {@code rtEnds}, its stamp in {@code seqs} and the operation that wrote it in {@code ops} (each
     * negative for none), by writer {@code gen}; with {@code igEnds}, the paths of a row's fields left out of
     * it follow its routing value.
     */
    Pointer infino_prepare_batch_meta(
        Pointer h,
        String name,
        byte[] buf,
        long bufLen,
        int[] idEnds,
        int[] srcEnds,
        int[] rtEnds,
        long[] seqs,
        long[] ops,
        long gen,
        int[] igEnds,
        int count
    );

    /** Why the last prepare on this thread returned null, as {@code {"error", "status"?}}; null when it did not fail. */
    Pointer infino_prepare_error();

    /**
     * Append prepared batches in one commit and release them; the rows whose ids
     * are in {@code replaced} replace the table's rows under those ids in the
     * same mutation (null or zero for a plain append). {@code seqs} holds the
     * sequence number of every document, batch after batch in order (null or
     * zero for none). {@code versions} (null for none) holds
     * {@code versionsCount} versions, as many as {@code seqs}: each document's
     * {@code _version} in proxy mode.
     */
    Pointer infino_append_prepared(
        Pointer h,
        String name,
        Pointer[] prepared,
        int count,
        String[] replaced,
        int replacedCount,
        long[] seqs,
        int seqsCount,
        long[] versions,
        int versionsCount
    );

    void infino_free_prepared(Pointer prepared);

    /**
     * The rows of a prepared batch the table refuses, as {@code [{"i": .., "reason": ..}]};
     * null for a null handle. The handle stays the caller's.
     */
    Pointer infino_prepared_failed(Pointer prepared);

    /**
     * Tombstone every row under one of {@code osids}: 0, or a negative code,
     * -3 when the hosted service turned the delete away for the account's
     * request rate, -4 when it could not be reached or did not answer, -5
     * when the engine had no room for it in the node's memory budget, and
     * -6 when another node has taken over the table's writes
     * (see {@link InfinoNative#deleteFailed}).
     */
    int infino_delete_osids(Pointer h, String name, String[] osids, int count);

    /** One id's source as {@code {"source": ..}}, null when the table holds no such id; {@code {"error": ..}} when the lookup fails. */
    Pointer infino_get(Pointer h, String name, String osid);

    /** One id's raw source as of the table's latest commit; "" when the table holds no such id, null when the lookup fails. */
    Pointer infino_get_latest(Pointer h, String name, String osid);

    /** The sources of several osids at once, as a JSON object from each id the table holds to its source. */
    Pointer infino_get_many(Pointer h, String name, String[] osids, int count);

    /** One id's document as {@code {"doc": {"source", "seq", "routing"}}} ({@code routing} left out for none), null when the table holds no such id; {@code {"error": ..}} when the lookup fails. */
    Pointer infino_get_doc(Pointer h, String name, String osid);

    /**
     * The documents of several osids, as {@code {"docs": {id: doc}}} with each
     * doc {@code {"source", "seq", "routing"}} as {@link #infino_get_doc} gives
     * it; an id the table does not hold is absent. {@code {"error": ..}} when a
     * lookup fails.
     */
    Pointer infino_get_docs(Pointer h, String name, String[] osids, int count);

    /** {@link #infino_get_docs} as of the table's latest commit. */
    Pointer infino_get_docs_latest(Pointer h, String name, String[] osids, int count);

    /**
     * The sequence number and version of each of several osids the table
     * holds, as {@code {"stored": {id: {"seq": n, "version": n}}}} (each null
     * where the row holds none); an id the table does not hold is absent. As
     * of the table's latest commit when {@code latest} is not 0.
     * {@code {"error": ..}} when a lookup fails.
     */
    Pointer infino_stored(Pointer h, String name, String[] osids, int count, int latest);

    int infino_drop(Pointer h, String name);

    int infino_optimize(Pointer h, String name);

    /**
     * Take over table {@code name}'s writes as the writer of {@code epoch}
     * under {@code scope}: {@code {"seq": first}}, {@code {"unsupported": true}},
     * or an error object, marked {@code "fenced": true} when a later writer
     * took the table over (see {@link InfinoNative#takeOver}).
     */
    Pointer infino_take_over(Pointer h, String name, String scope, long epoch);

    /**
     * Whether this node still writes table {@code name}: {@code {"writes": true}},
     * or an error object, marked {@code "fenced": true} when a later writer
     * committed (see {@link InfinoNative#checkWriter}).
     */
    Pointer infino_check_writer(Pointer h, String name);

    int infino_optimize_edges(Pointer h, String name);

    Pointer infino_sql(Pointer h, String sql);

    /**
     * The rows of {@code sql} column by column ({@link InfinoRow#of}): {@code len}
     * bytes, for {@link #infino_free_bytes}, or with a {@code len} of -1 a string:
     * an error, or {@code null} when their values pass {@code maxBytes}.
     */
    Pointer infino_sql_columns(Pointer h, String sql, int maxBytes, long[] len);

    void infino_free_bytes(Pointer bytes, long len);

    /** {@link #infino_sql} reading each table's latest commit: for a read whose answer decides what a write does. */
    Pointer infino_sql_latest(Pointer h, String sql);

    /** Keep the connection the latest reads go through open until {@link #infino_release_latest}; without a hold it closes after each. */
    void infino_hold_latest(Pointer h);

    /** Let go of a hold {@link #infino_hold_latest} took. */
    void infino_release_latest(Pointer h);

    /** Close the connection the latest reads go through, held or not, so the next opens it afresh without the table handles it held. */
    void infino_forget_latest(Pointer h);

    /**
     * Move the connection's view of each of the {@code count} tables
     * {@code names} to its latest commit, for a refresh, the tables side by
     * side: how many tables' pointers could not be read, or -1 for a bad
     * argument.
     */
    int infino_refresh_views(Pointer h, String[] names, int count);

    /** Keep at most {@code bytes} in each table's disk cache on the connections opened from here on (0 for 90% of the cache's disk). */
    void infino_set_cache_budget_bytes(long bytes);

    /**
     * Hold the node's connection, opened from here on, to {@code bytes} of memory (0 to measure only): what its writes
     * and searches hold at once, past 90% of which a call is refused as over budget. The connection the latest reads
     * go through takes none.
     */
    void infino_set_memory_budget_bytes(long bytes);

    /**
     * Keep up to {@code bytes} of decoded columns across statements, for the whole process (0 for none). Call it
     * before any connection opens: 1 when it took effect, 0 when the cache was already built, keeping its size.
     */
    int infino_set_decoded_column_cache_bytes(long bytes);

    /** For tests: open the connections from here on under a read staleness window of {@code ms} milliseconds (0 for the engine's default). */
    void infino_set_read_staleness_ms(long ms);

    /** Name the Azure storage account an {@code az://} URI's container lives in, for the connections opened from here on. */
    void infino_set_azure_account(String account);

    /** The indices a caller's read-only statement reads, as {@code {"indices": [..]}}, or an error with its status. */
    Pointer infino_sql_indices(String sql);

    /**
     * The names a statement reads relations by, as {@code {"tables": [..]}}, or an error for one that does not parse:
     * for a statement to go through the connection of the database its tables live in (see {@link InfinoNative}).
     */
    Pointer infino_sql_tables(String sql);

    /** A caller's read-only statement run through the views {@code views} gives each index it reads (see {@link InfinoSql}). */
    Pointer infino_sql_read(Pointer h, String sql, String views);

    /** {@code sql} with each index replaced by its view in {@code views}, unrun: {@code {"sql", "masked"}}, or the refusal. */
    Pointer infino_sql_rewrite(Pointer h, String sql, String views);

    Pointer infino_bm25(Pointer h, String name, String column, String query, String mode, int k);

    Pointer infino_sorted(Pointer h, String name, String column, int descending, int k, int withSource);

    Pointer infino_count(Pointer h, String name, String column, String query, String mode);

    Pointer infino_count_where(Pointer h, String name, String predicatesJson);

    Pointer infino_count_intervals(Pointer h, String name, String column, String intervalsJson);

    Pointer infino_count_from_index(Pointer h, String name, String predicate);

    Pointer infino_may_match(Pointer h, String name, String predicate);

    Pointer infino_storage_bytes(Pointer h, String name);

    Pointer infino_value_counts(Pointer h, String name, String column, int maxRows);

    Pointer infino_value_counts_top(Pointer h, String name, String column, int top);

    Pointer infino_token_match(Pointer h, String name, String column, String query);

    Pointer infino_knn(Pointer h, String name, String column, String embJson, int k);

    Pointer infino_hybrid(Pointer h, String name, String textColumn, String textQuery, String vectorColumn, String embJson, int k);

    void infino_free_string(Pointer s);
}
