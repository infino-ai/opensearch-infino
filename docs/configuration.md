# Configuration

**None of this has to change for a default run.** Every setting below has a default that works as it is. The [quick start](../README.md#quick-start) and the [getting-started guide](getting-started.md) don't ask you to set any of them: every index the cluster creates is Infino-backed, with its table compacted every 60 seconds, and the guide's account step fills in the account settings for you. Where the tables live is the one choice a node makes, and `INFINO_STORAGE` in Docker Compose (or `run.sh`) makes it (see [where the tables live](../README.md#install-on-a-cluster)).

Come here when you want to:

- change how a single index is served (proxy mode, a named table, a graph of edges);
- read a table loaded outside OpenSearch, without reindexing it ([Attaching to an existing table](#attaching-to-an-existing-table));
- refuse searches that would read a very large table whole ([Very large tables](#very-large-tables));
- tune the node: its hosted account, its cache, its write batches.

**Contents:** [Index settings](#index-settings) · [Node settings](#node-settings-opensearchyml) · [JVM properties](#jvm-properties-configjvmoptions-or-opensearch_java_opts) · [Attaching to an existing table](#attaching-to-an-existing-table) · [Very large tables](#very-large-tables)

## Index settings

| Setting | Default | |
|---|---|---|
| `index.infino.enabled` | on (`infino.index.default_enabled`) | Whether the index is Infino-backed. |
| `index.infino.mode` | a new index: the node's `infino.index.mode` (`proxy` unless set) | `proxy` or `shard`; fixed at creation. The plugin stamps every new Infino-backed index with its mode. An index without the setting (one created before indices were stamped) is read as `shard`, the setting's own default, which `include_defaults` reports. `default`, shard mode's former name, is read as `shard`. See [How it works](../README.md#how-it-works). |
| `index.infino.table` | derived from the index's name | The table behind the index, named explicitly, to reattach a recreated index to its rows. A named table is kept when its index is deleted. |
| `index.infino.attached` | `false` | The table named in `index.infino.table` was made outside the plugin: it is read as it is and never changed. Fixed at creation. See [Attaching to an existing table](#attaching-to-an-existing-table). |
| `index.infino.database` | none: the node's own | The database the index's table lives in, apart from the node's: one of `infino.databases`, on the node's own storage or the hosted service. Fixed at creation; an index that names one is created in proxy mode, and one in shard mode is refused. With the security plugin, a request or template that sets it needs the right to manage the cluster. An index in a database is not resized. See [A database per tenant](../README.md#a-database-per-tenant). |
| `index.infino.search.window.field` | none | The date field a search's span of time is read from, for `index.infino.search.window.max`. Dynamic. |
| `index.infino.search.window.max` | none | The widest span of that field one search may list documents or break them into groups over, such as `1d`. A wider search, or one that names no range with both ends, is refused at once with a 400, and the table is not sent it. A count, and a sum, average, minimum, maximum or value count with no hits beside them, are answered over any span, unless the query compares words with keyword, number or date fields it does not name one by one (see [Very large tables](#very-large-tables)). The span is measured as the statement reads it: each end in the range's format or the field's, an inclusive upper end to the last instant of what it names (`now/y` to `now/y` is a year). `_delete_by_query`, `_update_by_query` and `_reindex` search first, so on such an index they need the same range. The SQL routes are not held to it. For a table too large to read whole on a visitor's request, where such a search would run for minutes and hold a search thread of the node until it ends. Dynamic. |
| `index.infino.search.phrases` | `true` | Whether a search may ask for a phrase on a text field (`match_phrase`, a `multi_match` of type `phrase`, a quoted run of a query string), in its query, its post filter, a filter aggregation or a rescore. Words reach the table as a filter beside the search's other clauses; a phrase reaches it as a lookup of its own over every row, which no range narrows, and on a very large table that lookup does not finish. Set to `false`, such a search is refused at once with a 400, a count included. A phrase query on a keyword, number or date is a comparison and is always served. Independent of the window settings. Dynamic. |
| `index.infino.optimize_interval` | `60s` | How often the table is compacted (5 seconds at least; off for a hosted account, which compacts its own tables). It also moves new vectors into the vector index, so recall stays low for up to one interval after a bulk load (see #407). |
| `index.infino.edges` | `false` | The index holds a graph's edges, for `graph_walk` and `graph_rank` in [SQL](../README.md#sql). Fixed at creation. |

Two more index settings belong to the plugin, and no request sets them: `index.infino.rebuilt` marks an index a node recreated from the registry over a table that already held rows (see [Stateless nodes](../README.md#hosted-account-and-stateless-nodes)), whose documents are rebuilt from the table, as any primary's are that starts empty over a table holding rows (one allocated empty after its copies were lost, say); and the private `index.infino.table_claimed` records whether the index was given its table when it was created (see the next paragraph).

A table backs one live index. If two indices name the same table (explicitly, or by names that map to one table, such as `logs.app` and `logs_app`), the older one is served from it and the other is refused, even after the older one is deleted. With the security plugin, setting `index.infino.table` in a create, resize, rollover or template request needs the right to manage the cluster.

## Node settings (`opensearch.yml`)

| Setting | Default | |
|---|---|---|
| `infino.index.default_enabled` | `true` | Whether new indices are Infino-backed unless their settings say otherwise. Set it the same on every node: the cluster manager's value decides a new index, while the node a bulk arrives at uses its own to choose the path of the bulk that creates it, and a bulk sent down the shard path to a new proxy-mode index lands where no search finds it. |
| `infino.index.mode` | `proxy` | The mode a new Infino-backed index is created in when its settings and templates name none: `proxy` or `shard`. `shard` needs `infino.shard_mode.enabled` on. Set it the same on every node. A cluster upgraded from a release that created shard-mode indices sets it to `shard` to keep creating them (see [Upgrading a cluster that holds shard-mode indices](../README.md#upgrading-a-cluster-that-holds-shard-mode-indices)). An existing index keeps its mode. |
| `infino.shard_mode.enabled` | `true` (`false` when neural search is installed) | Whether this node serves shard-mode indices. Off: it serves proxy mode only. Its former name, `infino.default_mode.enabled`, is still read when it is unset. |
| `infino.platform.url` | none | The hosted service the tables live on. |
| `infino.platform.database` | the cluster's name | The account's database. |
| `infino.platform.api_key` | none | The account's key, in the keystore. `INFINO_API_KEY` in the environment is read when it is unset. |
| `infino.platform.default_url` | `https://api.platform.infino.ws` | The service a trial or a `PUT` of the account is sent to when the request names none. |
| `infino.platform.read_window` | `1s` | How long a read on the hosted service may be answered from a snapshot taken before a write. A refresh waits this long after the last write it covers, so the search after it sees the writes. A get or multi-get never answers from before a write: in shard mode a document written within this window is read from memory, so each shard keeps the writes it committed within the last window in memory, up to 64 MB of source (past that, a commit waits out the window before it is acknowledged), and drops them once the window has passed; in proxy mode, a get goes to the node that writes the table and waits for the rest of the window after that node last wrote the document. A get through a document rule waits that way in either mode, and so does a get in the first window after a node takes a shard over. `0` waits for nothing. Not used with the node's own storage. |
| `infino.cache.dir` | `infino-cache` under the node's first data path | Where the engine keeps a local copy of what it reads from the node's storage. Not used with a hosted account. |
| `infino.cache.size` | `0` | The most the engine's disk cache keeps for each index, such as `200gb`. `0` lets each index's cache grow to 90% of the disk `infino.cache.dir` is on, so set it when that disk holds anything else. Not used with a hosted account. |
| `infino.connection.memory_budget` | sized from the node | The native memory the engine's writes and searches on this node may hold at once: the rows a commit builds, a SQL statement's sorts, joins and aggregations, a vector search, and what it reads from storage or downloads into its cache (with no room those reads skip reading ahead and caching instead of being refused). Static. Unset, it is what the node's memory (its container's limit where it has one) leaves after the JVM heap, 1 GB for the rest of the JVM and a quarter for the files a search has open at once, and at least 1 GB: about 3 GB on a 16 GB node at OpenSearch's recommended heap of half its memory (3072 MB under a 16 GB container limit; a machine that reports a little less memory than it is sold as gets a little less), about 7 GB on a 32 GB one, about 16 GB on a 64 GB one with a 31 GB heap, and more with a smaller heap. Each node sizes it from the memory it sees, so where several nodes share a machine without a container limit each, set it on each. The node logs the size, in whole megabytes, and how it got it at start. `0` sets no bound; any other value must be at least `512mb`, in whole units as every size OpenSearch reads (`1536mb`, not `1.5gb`). Apart from this setting, under a cgroup v2 memory limit (a container's, say) the engine refuses a SQL statement with a 429 while the process holds more than 90% of that limit; a write that repairs an id holding no row or several reads that id's rows with such a statement first on the node's own storage, so it is refused then as a write the budget refused (below). When a call would take it past 90%: <ul><li>a search, count or SQL statement that cannot get its memory is answered 429, with the error type `infino_exception` (in shard mode, a search any of whose shards is refused fails whole with that 429, carrying the type at the top, unless it asks for partial results with `allow_partial_search_results=true`, which answers from the other shards as stock does and names the refused ones as failed; refused on every shard as it searches, or with `allow_partial_search_results=false` (or the cluster's `search.default_allow_partial_results: false`), it fails as `search_phase_execution_exception` with `infino_exception` as the root cause, with the shard's 429 unless another shard failed with a server error) rather than the `rejected_execution_exception` stock OpenSearch gives a rejected search, so a client that retries by type rather than by status does not retry it;</li><li>a write is refused before anything is built: in proxy mode its bulk item is answered 429; in shard mode the client already has its answer, and the shard's next commits try the write again, after a pause when a commit could take none of its writes, so nothing OpenSearch acknowledged is lost; a refresh asked for (`refresh=true`, `POST _refresh`) tries the commit once during such a pause, so a search after it finds the writes unless the budget still has no room for them; while they pause, the shard answers new writes 429 once too many wait for a commit;</li><li>a document that alone may need more than the budget allows is refused with a 400 naming this setting; raise the setting to index it. In shard mode the check before the write is acknowledged counts generously, so it can refuse a document just under the limit, rather than acknowledge one the engine can never write; in proxy mode the engine's own charge decides;</li><li>a document OpenSearch acknowledged where the budget was larger (before the setting was lowered, or on a node with more memory before a recovery or a move) that alone needs more than it allows is set aside, never written outside the budget: the shard's other writes and its recovery go on, a get by id still returns it (one through a document rule or a filtering alias answers 503), but a search does not find it (it finds the version before it, if any) until it is written. The node logs an error naming this setting when it sets it aside, then, at most every 10 minutes while the shard commits other writes, a warning with the operation the shard keeps its history from for it and how many operations that history holds; that history stays on the shard's disk meanwhile, and every primary move, promotion or restart of the primary writes all of it to the table again with the shard's operations blocked, so the longer it waits the longer they are blocked each time. The documents set aside are held in the JVM heap until the shard opens again. Raise the setting on the nodes that hold the shard's copies and restart them, or move the primary to a node with a larger one: the engine tries it again as it opens. A newer write of its id replaces it.</li></ul>The engine charges a write by an estimate of the rows it builds, so on today's engine it rarely refuses one. It does not bound the node's memory: outside it are, among others, compaction past what the budget has room for (a merge charges its files while there is room and then runs uncharged), the batches a SQL statement streams between its steps, the file metadata, files mapped from disk and memory freed but not yet returned. The default leaves no room of its own, on any node, for what the budget does not count (compaction past it, the batches a SQL statement streams between its steps, files mapped from disk, memory freed but not yet returned); where those run near a container's limit, set it lower. On a node of 8 GB or less at the recommended heap the default is its 1 GB floor, which may be more than the node leaves; set it there to suit the node. Not used with a hosted account. |
| `infino.databases.<name>.uri` | none | On the node's own storage, the storage of the database `<name>` (`file://`, `s3://` or `gs://`), apart from `infino.uri` and from every other database's: one that is the same, or lies within or around it, fails the node's start. Set it the same on every node. Not used with a hosted account, whose databases are the ones of their names on the account. |
| `infino.databases.<name>.api_key` | the account's key | A key of the database's own on the hosted service, in the keystore of every node. On the hosted service, a database is taken only when the node is configured with it under `infino.databases.<name>`, so set this for each database indices may name. Mint it with a database pattern that matches that database alone, and the service refuses it every other database. |
| `infino.databases.<name>.memory_budget` | an even share | The native memory the database's connection may hold at once, out of `infino.connection.memory_budget`. Unset, the node's budget is shared evenly among the node's own connection and each database configured with a URI; the node's own connection keeps what the databases leave. While the node's budget is bounded, each connection's budget, set or shared, is at least `512mb`: `0`, a smaller value, an even share under it, or budgets that leave the node's own connection less, fail the node's start. Not used with a hosted account. |
| `infino.sql.max_result_size` | `http.max_content_length` | The largest SQL result, as JSON; a statement whose result is larger is refused with a 400. |
| `infino.storage.id` | set by the cluster | Persistent cluster setting (`PUT _cluster/settings`). The token of the storage the cluster's Infino indices live on, recorded from the data nodes' reports: the token more than half of them report, or, once all have reported, the one most report. A node whose storage has another token gets no Infino shards and answers 503 (see [Every node must see the same storage](../README.md#install-on-a-cluster)). Clear it when the cluster moved to other storage on purpose. |
| `infino.skeleton_rebuild.paused` | `false` | Dynamic (`PUT _cluster/settings`). Holds the skeleton rebuild of an index recreated over a table that has rows, until it is cleared. Meanwhile a search of the index that returns hits answers 503 with a `Retry-After` header (a search over several shards fails whole), `_count`, `size: 0` searches and aggregations answer in full, and writes look ids up in the table. |

## JVM properties (`config/jvm.options` or `OPENSEARCH_JAVA_OPTS`)

| Property | Default | |
|---|---|---|
| `infino.lib` | the bridge the plugin's zip bundles for the node's arch (Linux x86_64 and aarch64); else `libinfino_capi.so` on the library path | The native bridge. Set it for a bridge of your own build: on macOS, the `.dylib`; on a Linux older than glibc 2.28, such as Amazon Linux 2, one built there. |
| `infino.uri` | `memory://` | Where the tables live without an account: `file://`, `s3://`, `gs://` or `az://container/prefix`. |
| `infino.azure.account` | none | The Azure storage account an `az://` URI's container is in. Required for `az://`; the VM's managed identity signs the requests. |
| `infino.engine.batch.docs` | `50000` | Shard mode: the most documents a shard's batch holds before it commits on its own, between refreshes. |
| `infino.engine.batch.bytes` | 64 MiB | Shard mode: the most source bytes a shard's batch holds before it commits on its own. |
| `infino.engine.copies.wait.ms` | `60000` | Shard mode: how long a refresh, flush or hand-off waits for the shard's copies to hold the operations it covers. |
| `infino.batch.docs` | `1000000` | Proxy mode: the most documents a table's write batch holds while its appends run. Past it, bulks to the table get 429 until an append takes the batch. |
| `infino.batch.bytes` | an eighth of the heap | Proxy mode: the most source bytes every table's write batch holds together while appends run. Past it, bulks to a table with an append running get 429. |
| `infino.batch.concurrency` | half the `infino_append` pool, at most 2 on the node's own storage | Proxy mode: the most appends to one table that run at once. Unset, it follows the account: setting or forgetting one applies to the next append. Two let one batch build while the other publishes; more split the bulks into smaller commits, which load slower. Appends that name the same document id never run at once. |
| `infino.nested.candidates.max` | `10000` | The most documents a `nested` query may leave to check entry by entry; past it the query is refused. |

## Engine settings (`/etc/infino/config.yaml`)

The engine's built-in defaults need no change. To override one, for example while benchmarking, set it in `/etc/infino/config.yaml` on each node; the engine reads that file over its defaults. A node reads the file once, when it starts, so a change needs a restart. Set the same file on every node.

The plugin does not use the file's `storage:` block: where the tables live is `infino.uri` or the account, and the node's cache is `infino.cache.dir` and `infino.cache.size`.

## Attaching to an existing table

An index can read a table that was made and filled outside the plugin, such as one loaded through the engine or the hosted service:

```bash
curl -sk -u "admin:$OPENSEARCH_ADMIN_PASSWORD" -X PUT https://localhost:9200/pageviews -H 'Content-Type: application/json' -d '{
  "settings": { "index.infino.table": "pageviews", "index.infino.attached": true },
  "mappings": { "properties": {
    "time":  { "type": "date" },
    "title": { "type": "text" },
    "hits":  { "type": "long" }
  } }
}'
```

The mapping names the table's columns and the field type each is read as. It is checked against the table when the index is created: a table that does not exist, a field the table has no column for, or a column of another type, is refused with a 400 and no index is created. The settings and mappings of the templates the index's name matches are judged with the request's, as the cluster merges them. A table that cannot be read at that moment is not judged: the index is created, and answers each request with the reason once its shard has read the table.

- **The table is never changed.** Nothing is added to it when the index is created, it is not compacted, and it stays when the index is deleted.
- **Every write is refused** with a 403: index, update, delete, a write by query, and a document an ingest pipeline sends to the index from another one. A bulk request with an item for an attached index is refused as a whole, its items for other indices included; send those in a bulk of their own.
- **A template may set `index.infino.attached` and leave the table to the request** that creates the index. The two are checked together when the index is created.
- **The mapping is fixed when the index is created.** A mapping update is refused with a 400. For a different mapping, delete the index and create it again: it holds no data of its own.
- **A document is a row.** Its `_id` is the engine's row id, and its `_source` is the row's columns; a null column is left out, and so is a vector or list column, which is searched but not returned. A date column is read as the instant its day starts at.
- **The index is served in proxy mode.** A request or a template that asks for shard mode is refused. One table backs the whole index whatever its number of shards, so give it one shard.
- **A `text` field needs a full-text index on its column.** One without positions matches and ranks terms; a phrase query needs positions. A column with a full-text index is searched as text only when its field is mapped as `text`: mapped as `keyword`, or left out of the mapping, it is compared whole.
- **A table with a column named `score`, `osid`, `source` or `osseq` is not attached to.** A search gives each row's score under the first, and the plugin reads a document through the others.
- **A column the table's owner removes later** is noticed by a statement that fails on it, which then runs again over the columns the table holds now. A ranked search (`match`, k-NN, hybrid) does not: create the index again after such a change.
- A table the plugin wrote is not attached to. Name it in `index.infino.table` without this setting.

## Very large tables

On a table of billions of rows, some searches read every row: listing hits over all time, grouping by terms over all time, or a phrase, which the table looks up over every row whatever range the search names. Such a search can run for minutes and hold one of the node's search threads until it ends. Three dynamic index settings refuse these at once with a 400, before the table is sent anything:

```bash
curl -sk -u "admin:$OPENSEARCH_ADMIN_PASSWORD" -X PUT https://localhost:9200/pageviews/_settings -H 'Content-Type: application/json' -d '{
  "index.infino.search.window.field": "time",
  "index.infino.search.window.max": "1d",
  "index.infino.search.phrases": false
}'
```

- **`index.infino.search.window.max`** with **`index.infino.search.window.field`**: a search that lists hits or breaks them into groups must name a range on that field, with both ends, no wider than the maximum. The refusal says the span that is allowed. A count, and a sum, average, minimum, maximum or value count with no hits beside them, are answered over any span.
- **`index.infino.search.phrases: false`**: a phrase query on a text field is refused, a count included. Words are still served.
- **`index.query.default_field`**: a `query_string`, `multi_match` or `simple_query_string` that names no fields searches these fields, every field (`*`) unless set. This is what Dashboards' Discover sends for the words typed in its search bar. On a keyword, number or date field each word is compared with the whole value, and where the field's column has no index of its own (a number or a date, and every column of an attached table) that reads each row the search covers. Setting the default fields to the text fields keeps such a search on their full-text indexes:

  ```bash
  curl -sk -u "admin:$OPENSEARCH_ADMIN_PASSWORD" -X PUT https://localhost:9200/pageviews/_settings -H 'Content-Type: application/json' -d '{
    "index.query.default_field": ["title"]
  }'
  ```

  A word is then found only in those fields, as on any index with that setting. With `index.infino.search.window.max` set, a count whose query reaches a keyword, number or date field this way (no fields, or a pattern such as `*` in `fields`) is held to the span as a listing is. A query string that matches everything (`*`) or whose every clause names its field (`level:error`) reaches no field this way, so its count is answered over any span.

The [index settings](#index-settings) table gives each in full. They suit an [attached](#attaching-to-an-existing-table) table that a visitor searches through the node.
