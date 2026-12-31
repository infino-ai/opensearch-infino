# Infino for OpenSearch

[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)

> We're live on Product Hunt today. Questions, feedback and bug reports are welcome there or in the issues: [Infino for OpenSearch on Product Hunt](https://www.producthunt.com/posts/infino-for-opensearch).

An OpenSearch plugin that stores your indices in [Infino](https://github.com/infino-ai/infino) tables instead of Lucene. Infino is an Apache-2.0 retrieval engine, written in Rust, that keeps its tables on object storage and runs SQL, full-text and vector search over them. The documents live on storage you choose (a local disk, an S3, GCS or Azure bucket, or a hosted Infino account), and OpenSearch's REST API, Dashboards, security plugin and cluster management work unchanged.

- **The same APIs.** Clients and Dashboards talk to the node through OpenSearch's own REST API. An index keeps its name, mapping, settings and aliases.
- **One engine for every query.** Full-text search (BM25), vector search (kNN and hybrid) and SQL run on the same tables.
- **Stateless nodes.** A node with an empty data directory brings every index back from storage, with its mapping and aliases.
- **Not a fork.** The plugin installs into a released OpenSearch: 3.9.0 or 3.10.1.

**Status.** A query the table does not serve yet is refused with an error that names it, though some searches it does serve can still answer differently from stock OpenSearch with no error. OpenSearch's own YAML REST suite runs against the plugin in both modes, and the tests it does not pass yet are listed, each with its reason, in `plugin/src/yamlRestTest/core-denylist.txt`. The plugin is tested on 3.9.0 and 3.10.1 with local storage and Dashboards; S3 and GCS buckets are not tested yet. CI runs `gradle check` on both.

**Contents:** [Quick start](#quick-start) · [Getting started guide](docs/getting-started.md) · [How it works](#how-it-works) · [Install on a cluster](#install-on-a-cluster) · [Hosted account and stateless nodes](#hosted-account-and-stateless-nodes) · [Settings](#settings) · [Configuration](docs/configuration.md) · [SQL](#sql) · [What is supported](#what-is-supported) · [Writes](#writes) · [Build and test](#build-and-test) · [Repository layout](#repository-layout) · [License](#license) · [Contributing and security](#contributing-and-security)

## Quick start

Run OpenSearch 3.10.1 with the plugin from the published image. You need only Docker:

```bash
docker run -d --name opensearch-infino -p 9200:9200 \
  -e discovery.type=single-node \
  -e OPENSEARCH_INITIAL_ADMIN_PASSWORD='<password>' \
  ghcr.io/infino-ai/opensearch-infino:latest
until curl -sk -o /dev/null -w '%{http_code}' -u "admin:<password>" https://localhost:9200/_cluster/health | grep -q 200; do sleep 5; done
curl -sk -u "admin:<password>" https://localhost:9200/_cat/plugins
```

The password needs an upper-case letter, a lower-case letter, a digit and a symbol. The node serves HTTPS with the security plugin's demo certificate, hence `-k`. For its first seconds it answers `OpenSearch Security not initialized`, while the security plugin reads its configuration from the table; the loop waits that out.

- **OpenSearch 3.9.0:** `ghcr.io/infino-ai/opensearch-infino:opensearch-3.9.0`. To pin the plugin's version too, use `:<version>-opensearch-<release>`, such as `:1.0.0-opensearch-3.10.1`.
- **Keeping the data:** the tables live inside the container and go with `docker rm`. To keep them, add `-v opensearch-data:/usr/share/opensearch/data -v infino-data:/usr/share/opensearch/infino/data`.
- **Where the tables live:** the `INFINO_*` variables pick it, as in Docker Compose below: `-e INFINO_STORAGE=cloud -e INFINO_API_KEY=<key>` for an [Infino account](#hosted-account-and-stateless-nodes), or `-e INFINO_URI=s3://bucket/prefix` for a bucket. `docker/infino-entrypoint.sh` lists them all.
- **Shard mode:** the image leaves out the neural search plugin, so the node serves both modes (see [Neural search](#neural-search)).

**Into your own cluster.** On every node, install the zip for its OpenSearch release (Linux on x86_64 or aarch64), here 3.10.1:

```bash
bin/opensearch-plugin install https://github.com/infino-ai/opensearch-infino/releases/download/v1.0.0/infino-engine-1.0.0-os3.10.1.zip
```

[Install on a cluster](#install-on-a-cluster) has the zip for every release and the settings to choose where the tables live.

### Build from source

Two ways to build the plugin from this checkout and run a node with it:

- **a) Docker Compose:** builds the plugin and runs OpenSearch in a container. You need only Docker.
- **b) Local build:** builds the plugin on your machine and installs it into an OpenSearch distribution you've downloaded.

#### a) Docker Compose

Docker builds the bridge and the plugin inside the image, so you need neither Rust nor a JDK. Copy `env.example` to `.env` and fill it in before the first start:

```bash
cp env.example .env           # set OPENSEARCH_ADMIN_PASSWORD, and INFINO_API_KEY for an Infino Cloud account
docker compose up --build -d  # the first build compiles the bridge: about 15 minutes
until curl -sk -o /dev/null -w '%{http_code}' -u "admin:<password>" https://localhost:9200/_cluster/health | grep -q 200; do sleep 5; done
curl -sk -u "admin:<password>" https://localhost:9200/_plugins/_infino/account
```

The node answers `OpenSearch Security not initialized` for its first seconds, while the security plugin reads its configuration from the table; the loop waits that out.

`INFINO_STORAGE` in `.env` picks where the tables live: `local` (the default, a Docker volume, or a bucket named by `INFINO_URI`), `cloud` (an [Infino account](#hosted-account-and-stateless-nodes), with `INFINO_API_KEY`) or `memory`. `OPENSEARCH_VERSION` picks the release; `env.example` lists every option. The node serves HTTPS with the security plugin's demo certificates, hence `-k`; set `TLS_CERT` and `TLS_KEY` in `.env` to serve your own certificate instead, on both OpenSearch and Dashboards. `docker compose --profile dashboards up` adds Dashboards on port 5601.

The node's data volume belongs to the storage it was first started with, so to change `INFINO_STORAGE` (or the account, database or URI), run `docker compose down -v` first. This deletes the local volumes, including tables kept on `infino-data`. Use it between `memory` runs too.

#### b) Local build

You need a Rust toolchain (the Docker build uses 1.95.0), a JDK 21, Gradle 9, and an [OpenSearch 3.10.1 distribution](https://opensearch.org/downloads/) to run it in. For another release, set `OPENSEARCH_VERSION` and use the Gradle that release wants (see [Build and test](#build-and-test)).

**Using the full OpenSearch bundle.** The standard 3.10.1 download includes the security plugin. With an empty `opensearch.yml`, the security plugin stops the node at startup with `No SSL configuration found`. For a local node that answers plain HTTP, turn security off in `$DISTRO/config/opensearch.yml`:

```yaml
plugins.security.disabled: true
```

To keep security on, run `$DISTRO/opensearch-tar-install.sh` once with `OPENSEARCH_INITIAL_ADMIN_PASSWORD` set. It installs demo certificates, and requests then need `-k -u admin:<password> https://localhost:9200/...`, as in the guide.

The bundle also includes neural search, so the node serves proxy mode only (see [Neural search](#neural-search)).

```bash
./scripts/build.sh                                      # the native bridge and the plugin zip
DISTRO=/path/to/opensearch-3.10.1 ./scripts/run.sh      # install the plugin and start the node
```

OpenSearch 3.9.0 and 3.10.1 need Gradle 9.4.1 or later: an older Gradle stops with `Gradle 9.4.1+ is required`.

`run.sh` keeps the tables in `data/` at the repository's root. Set `INFINO_URI=s3://bucket/prefix` or `gs://bucket/prefix` to keep them in a bucket instead; see [where the tables live](#install-on-a-cluster) for the credentials it uses.

### Try it

[Getting started](docs/getting-started.md) walks through the rest: create an index, load 100,000 sample log events (or your own data), and search them with full-text queries, aggregations, vector and hybrid search, and SQL. It keeps the tables on a hosted Infino account; to keep them on the node's own storage instead, skip its step 2. Every index the cluster creates is backed by Infino, so an index needs no setting of its own.

## How it works

The plugin has two parts: a Java plugin (`plugin/`) and a native bridge (`infino-capi/`) over the [`infino`](https://crates.io/crates/infino) crate, which it calls through JNA. Each index is backed by a table, which the bridge declares from the index's mapping:

| Mapping | Column |
|---|---|
| `date` | a timestamp column, with a range index unless the mapping says `"index": false` |
| numeric types | a numeric column, with a range index unless the mapping says `"index": false` |
| `text` | a string column with its own BM25 index |
| `keyword` | a string column compared by exact value, with a term index that keeps each value whole (the engine's `keyword` analyzer), which counts its values for a terms aggregation. On a hosted account the column takes the default analyzer instead, and a terms aggregation counts with a statement, until the hosted service accepts the keyword analyzer ([#274](https://github.com/infino-ai/opensearch-infino/issues/274)) |
| `ip` | a string column that keeps each address in the one spelling stock prints it in (IPv4 in dotted decimal, an IPv4-mapped `::ffff:a.b.c.d` as its IPv4 address, any other IPv6 address compressed and lowercase), so a `term`, `terms` or `match` in any spelling of an address finds it, and a CIDR block, IPv4 or IPv6, finds the addresses it covers; `_source` keeps the address as written. A row written by an earlier release keeps the spelling it was written in: a term, or an IPv4 block, misses it when that spelling is not the one above (an IPv6 address in full or upper case, an IPv4-mapped address) until the index is reindexed. An IPv6 block finds it either way |
| `knn_vector` | a vector column, searched by the space type the mapping names |

The document id is a column too, with a term index.

A field the mapping does not index gets no column and is kept in `_source` only, as stock keeps it: anything under an object with `"enabled": false` (or every field, when the mapping sets that at its root), and a field the mapping does not name under `"dynamic": false`. Its value may take a different shape in each document. A field whose value also comes in several shapes (`geo_point`, `geo_shape`, `xy_point`, `xy_shape`, `join`, `completion`, `percolator`) is kept whole as one string column, so every shape is taken; a shape or a percolator query is kept as a short marker of its shape, as only `exists` reads it. A table written before this release may already hold a column for such a field; it keeps that column and the values in it, and later documents leave it empty.

A document that the declared columns cannot hold is refused as its own bulk item, with the reason.

An index is served in one of two modes, fixed when it is created:

| | **Proxy mode** (`index.infino.mode: proxy`, the default) | **Shard mode** (`index.infino.mode: shard`) |
|---|---|---|
| Writes | Bulk requests are answered before they are routed to a shard | OpenSearch's own write path: each primary shard writes its documents to its shard's table |
| Searches | Search, `_count`, each request of an `_msearch`, and get are answered from the table before any shard | Each shard's query phase is answered from its table |
| Lucene | Holds nothing; the index's one shard stays empty | Holds each document's id only |

A new index is in proxy mode unless its settings or a template set `index.infino.mode: shard`. To create new indices in shard mode instead, set `infino.index.mode: shard` in `opensearch.yml`. Set it the same on every node: the elected cluster manager's setting picks the mode, and any eligible node can be elected. A cluster upgraded from a release that created shard-mode indices does not keep doing so on its own; see [Upgrading a cluster that holds shard-mode indices](#upgrading-a-cluster-that-holds-shard-mode-indices).

An index keeps the mode it was created in, across restarts and upgrades. An index created in shard mode by a release from before proxy mode became the default stays in shard mode. Such an index may hold `index.infino.mode: default`, shard mode's former name, which is still read as shard mode, in index settings, templates and requests alike. A new index that gets shard mode from the node setting, not from its request or a template, is stamped `default` too, so a node of an earlier release can still open it during a rolling upgrade.

During a rolling upgrade, ask for shard mode as `index.infino.mode: default` (or through the node setting), not `shard`, in index settings and templates, until every node is upgraded. An earlier release accepts only `proxy` or `default`, so its nodes cannot open an index that says `shard`.

A node with `infino.shard_mode.enabled: false` serves proxy mode only. A search plugin that needs the node's query phase for itself, such as neural search, needs this (see [below](#neural-search)).

Writes are group-committed, and each table is compacted every 60 seconds (`index.infino.optimize_interval`), so a steady stream of events doesn't leave it as thousands of small files.

**Index size.** `_stats`, `_cat/indices` and the Index Management pages give an index's store size as the bytes of its tables' committed data files, plus its shards' own Lucene stores. The full-text term index is not counted, nor are files a delete or a compaction has replaced that wait for cleanup, so the table's directory on storage holds more (the term index alone is about 15 to 30% of it). The shards' Lucene stores are about 200 bytes a shard in proxy mode, and each document's id in shard mode. A table is counted on the primaries only, since every copy of a shard reads the same table, so `store.size` exceeds `pri.store.size` only by the replicas' Lucene stores. On a hosted account the node holds no table data to measure, and the size is the shards' Lucene stores alone.

## Install on a cluster

Each release of the plugin publishes a zip for every supported OpenSearch release, and an image of each. A zip installs only into the OpenSearch release it was built for. It carries the native bridge for Linux on x86_64 and aarch64, with glibc 2.28 or later (RHEL 8, Ubuntu 20.04, Debian 11 and Amazon Linux 2023 or later). The current release, 1.0.0:

| OpenSearch | Plugin zip | Image |
|---|---|---|
| 3.10.1 | [`infino-engine-1.0.0-os3.10.1.zip`](https://github.com/infino-ai/opensearch-infino/releases/download/v1.0.0/infino-engine-1.0.0-os3.10.1.zip) | `ghcr.io/infino-ai/opensearch-infino:opensearch-3.10.1` (also `:latest`) |
| 3.9.0 | [`infino-engine-1.0.0-os3.9.0.zip`](https://github.com/infino-ai/opensearch-infino/releases/download/v1.0.0/infino-engine-1.0.0-os3.9.0.zip) | `ghcr.io/infino-ai/opensearch-infino:opensearch-3.9.0` |

Zips are named `infino-engine-<version>-os<release>.zip`. [Releases](https://github.com/infino-ai/opensearch-infino/releases) has every version's zips, with their SHA-512 sums in `SHA512SUMS`. An image tag `:opensearch-<release>` follows the newest version of the plugin; `:<version>-opensearch-<release>` pins one.

Then, on every node:

**1. Install the plugin**, with the zip for the node's OpenSearch release:

```bash
bin/opensearch-plugin install -b https://github.com/infino-ai/opensearch-infino/releases/download/v1.0.0/infino-engine-1.0.0-os3.10.1.zip
```

The plugin loads the bridge its zip carries for the node's arch, and logs which one at start. To load a bridge of your own build instead, as on macOS or on a Linux older than glibc 2.28 such as Amazon Linux 2, build it with `./scripts/build.sh` (see [Build and test](#build-and-test)) and name it in `config/jvm.options` or `OPENSEARCH_JAVA_OPTS`:

```
-Dinfino.lib=/path/libinfino_capi.so
```

A zip built from source with `./scripts/build.sh` installs the same way, from `file:///path/infino-engine.zip`. On Linux it carries the bridge built with it, for that machine's arch only; on macOS it carries none, so name the `.dylib` with `-Dinfino.lib`.

**Memory beyond the heap.** The bridge's memory is native: it is not in the JVM heap, and `-Xmx` does not bound it, so leave room for it beside the heap on the machine or in the container's limit. The bridge's allocator is mimalloc 3.x. The bridge sets its purge delay to 1 ms instead of mimalloc's default of 1000, so freed memory goes back to the system a thousand times sooner (memory held for the allocator's shared arenas waits four times the delay: 4 ms instead of 4 s), at the cost of more system CPU. `MIMALLOC_PURGE_DELAY` in the node's environment, a whole number of milliseconds, overrides it (a value that is not one is ignored with a warning, and 1 applies): `0` keeps the least resident but costs more ingest speed and system CPU, and `1000` restores mimalloc's default. It must be set before `java` starts, since a `-D` property does not reach the allocator; under systemd, put it in `/etc/default/opensearch` (deb) or `/etc/sysconfig/opensearch` (rpm), or a unit drop-in.

**Memory for writes and searches.** The engine holds the rows a commit builds, a SQL statement's sorts, joins and aggregations, a vector search, and what it reads from storage in native memory, outside the JVM heap. The node setting `infino.connection.memory_budget` bounds what those hold at once: the engine refuses a call that would take it past 90%, and the plugin answers it with a 429 to send again later, instead of letting those calls grow the node's memory. Reads from storage are charged too, but with no room they skip reading ahead and caching instead of being refused; in shard mode a write already acknowledged is kept, and the shard tries it again after a pause. Unset, the node sizes it from its memory: what is left after the heap, 1 GB for the rest of the JVM, a quarter for the files a search has open at once and the decoded columns the engine keeps across searches (`infino.column_cache.size`, a sixteenth of the node's memory by default), and never under 1 GB. At OpenSearch's recommended heap of half the node's memory that is about 2 GB on a 16 GB node and about 5 GB on a 32 GB one; a smaller heap leaves more. The default leaves no room of its own for what the budget does not count, on any node; where that runs near a container's limit, set it lower. Where several nodes share a machine without a container limit each, set it on each node. The node logs the size it uses at start, in whole megabytes. `0` sets no bound. Like every size OpenSearch reads, the setting takes no fraction: `1536mb`, not `1.5gb`. The engine charges a write by an estimate of the rows it builds, so on today's engine it rarely refuses one. It does not bound the node's memory: outside it are, among others, compaction past what the budget has room for (a merge charges its files while there is room and then runs uncharged), the batches a SQL statement streams between its steps, the file metadata, files mapped from disk and memory freed but not yet returned to the system. A document already acknowledged that alone needs more than the setting allows (it was lowered, or the shard moved to a smaller node) is set aside, not written outside it, and the shard goes on: a get by id returns it, a search does not find it, and the node logs which setting to raise. Until then the shard keeps its history from that document, and every primary move, promotion or restart of the primary writes all of it to the table again with the shard's operations blocked; the document stays in the JVM heap. Raise it on the nodes that hold the shard's copies and restart them to write it. See [Configuration](docs/configuration.md#node-settings-opensearchyml).

**2. Choose where the tables live.** Every option serves the same OpenSearch APIs, and none writes anything to Lucene.

| Where | How | |
|---|---|---|
| In memory | nothing to set | Lost on restart; for trying things out. A single-node cluster only. |
| On local disk | `-Dinfino.uri=file:///abs/path` | A single-node cluster, or a directory every node mounts (the same share on every node). A directory on each node's own disk is two storages, not one. |
| In your bucket | `-Dinfino.uri=s3://bucket/prefix`, `gs://bucket/prefix`, or `az://container/prefix` with `-Dinfino.azure.account=<storage account>` | Every node pointed at it serves the same tables. The node uses the machine's own identity: an EC2 instance role for S3, with the bucket in `us-east-1`, the GCE service account (or the node user's gcloud application-default credentials) for GCS, or the Azure VM's managed identity (system-assigned, or a single user-assigned one), which needs a data role such as Storage Blob Data Contributor on the container; Azure account keys, SAS tokens and service principals are not supported. Keys in environment variables are not read. |
| On an Infino account | `infino.platform.url` in `opensearch.yml`, the key in the keystore | The hosted service runs the engine and manages the tables. See [Hosted account](#hosted-account-and-stateless-nodes). |

When both a URI and an account are set, the account is used. A key belongs to one platform: set `infino.platform.url` to the one that issued it.

In Docker on EC2, the container reaches the instance role only when the instance's metadata hop limit is 2 (`aws ec2 modify-instance-metadata-options --http-put-response-hop-limit 2`). With the default of 1 the node finds no credentials.

When the node starts, it checks once that it can use its storage, and waits at most 30 seconds, a hosted account included. For a local directory it writes a small file there and deletes it. For `s3://` it first asks the instance metadata service for a token, waiting 2 seconds, so a node with no credentials (the hop limit of 1 above) says so at once. For any storage it then lists the tables. If the check fails, the node logs one `ERROR` that names the storage, the reason and what to check. The node stops only when the failure will not pass on its own: the key or the credentials were refused, or the directory may not be written. On a timeout, a server error or a dropped connection it keeps starting, and each index tries the storage again when it is used. If a hosted open is still running when the 30 seconds are up, an index first waits for that open to return, which can take as long as the client's read timeout, and then tries again. The check does not yet catch a bucket or container that does not exist, or object-store credentials that may read but not write.

**Every node must see the same storage.** Every copy of a shard reads the same table, and every node reads tables for the requests it receives, so a node that sees other storage would answer with no documents and a 200. The plugin cannot tell from a path: `file:///data/infino` on two machines is two disks. So the storage holds a token: the first node to use a `file://`, bucket or hosted-account storage writes a small marker table (`os_-storage`) with a random token. Two hosted accounts whose databases have the same name hold two markers, so they are two storages. Memory's token names the node, as memory lives in one node's process. The cluster records a token as the persistent cluster setting `infino.storage.id` once more than half of the data nodes report it, or, short of that, once every data node has reported, the token most of them report. The node whose storage answers first never decides alone, and memory is never the cluster's storage unless the cluster is one node. A node whose storage has another token gets no shard of an Infino-backed index, answers 503 to the requests it would answer from its storage, and logs one `ERROR`:

```
[infino] this node does not see the cluster's Infino storage: expected token 3f2a..., node has 9c41... at file:///data/infino. Every node must see the same storage: ...
```

`GET _cluster/allocation/explain` gives the same reason for each copy left unassigned. The 503 tells the caller only that the node does not see the cluster's storage; where each storage is stays in the log and the explanation. During a rolling upgrade into this check, a node still on the earlier plugin version never reports, so it gets no new Infino shard until it is upgraded. The copy stays unassigned rather than answering short: an index whose only copy could go to such a node is red. To fix it, point every node at one storage (a bucket, a hosted account, or one directory every node mounts) and restart the nodes that differ. If the cluster moved to other storage on purpose, clear the recorded token with `PUT _cluster/settings {"persistent":{"infino.storage.id":null}}`: the cluster then records a token from the data nodes' reports again. Switching nodes to other storage through the [account route](#hosted-account-and-stateless-nodes) moves the cluster's token only once every data node sees that storage. Until then the nodes already switched are refused, and the others keep their shards.

**3. Start the node.** Every index is Infino-backed unless its settings say `index.infino.enabled: false`. To make the default off, set `infino.index.default_enabled: false` on the node. Give an index one shard and no replicas: the engine scales reads itself.

### Neural search

The standard OpenSearch bundle includes the neural search plugin, which takes the node's one query-phase searcher for its hybrid query; shard mode needs that searcher too. With neural search installed, the node serves proxy mode only and says so in its log. To use shard mode, remove it:

```bash
bin/opensearch-plugin remove opensearch-neural-search
```

Setting `infino.shard_mode.enabled: true` while neural search is installed stops the node, naming both ways out.

Neural search's queries run on Lucene's vectors, which an Infino-backed index does not keep. Use `infino_knn`, `infino_hybrid` or the k-NN plugin's `knn` query instead. To embed documents as they are indexed, use ml-commons' `ml_inference` ingest processor in place of neural search's `text_embedding`. The model is the same; you map its input and output to your fields:

```json
PUT _ingest/pipeline/embed
{"processors": [{"ml_inference": {
  "model_id": "<model id>",
  "input_map": [{"<model input>": "message"}],
  "output_map": [{"message_embedding": "<model output>"}]
}}]}
```

### Upgrading and downgrading

On local or bucket storage, upgrading to this version is one way for any index that gains a `keyword` field under it. A table's schema then carries the engine's `keyword` analyzer, which only engines from the release that carries [infino-ai/infino#1454](https://github.com/infino-ai/infino/pull/1454) can read. That covers a new index and also a `keyword` field added to an existing one, which a dynamic mapping does whenever a document brings a new string field (its `.keyword` sub-field). In practice, most live indices gain one soon after the upgrade.

- **No downgrade.** A plugin build whose engine predates that release cannot open these tables. Rolling back leaves them unreadable, not only slower.
- **No mixed-version cluster while such indices are written.** During a rolling upgrade, a primary on an upgraded node can declare a column that a node still on the old build cannot read. Upgrade every node, or stop writes to Infino-backed indices until every node runs the new build.

**The first write moves a table to a newer format.** From this version, every write to a table on local or bucket storage saves its metadata in a format that engines before 1.1.0 ([infino-ai/infino#1709](https://github.com/infino-ai/infino/pull/1709)) refuse to open. Plugin 1.0.0 runs engine 1.0.0. The background compaction writes too, so a table can move with no client writing to it. Tables written by earlier versions are still read.

- **No downgrade.** Once a table has moved, plugin 1.0.0 and earlier cannot open it.
- **Upgrade every node together.** In a rolling upgrade, a node still on the earlier version cannot load a table an upgraded node has written. Unlike the fence tokens below, nothing holds this off until every node is upgraded.

**A keyword array moves a table to a newer format.** Once a document gave a `keyword` field several values, builds on an engine before 1.4.1 can still read the table but refuse to write documents with such arrays to it.

**Fence tokens move a table to a newer format.** Writes carry fence tokens, so a writer that another node has replaced cannot commit late. The first time a node takes a table over, the table's manifest list moves to major 6, which engines before 0.13.11 ([infino-ai/infino#1590](https://github.com/infino-ai/infino/pull/1590)) cannot read.

- **When it happens.** Not while a node of an earlier version is in the cluster: until then writes carry no token, and a replaced writer is not cut off, as before. Once every node runs this version, each table's writer takes it over within seconds, even if nobody writes to the index. In shard mode the same holds for each shard's own table. From then on, a node takes a table over as soon as it becomes its writer, which includes starting up. A node tells the others its version with the node attribute `infino_fence`. A node without the plugin has no such attribute and holds this off too; each node logs a warning that names the nodes it waits for.
- **No downgrade after that,** and no node of an earlier version may join. Such a node does not always fail: if it already has a table open, `_search` and `_count` keep answering from before the move with a 200, while a get by id fails with a 503. Upgrade it.
- **During the upgrade, the last node of an earlier version should leave the cluster only to be upgraded.** Once it is out of the cluster, however short, the tables are taken over without it: a restart on the old version is enough. One that kept running, as after a network cut, answers as above when it comes back, until it is upgraded. Nothing is lost: writes sent to it go to the node that writes the table.
- **A rebuilt cluster.** An index imported as dangling into a new cluster keeps its tables, whose fence numbers come from the old cluster's state versions. Until the new cluster's state version passes them, a proxy-mode index refuses writes, and a shard-mode index's primaries fail to start; after `index.allocation.max_retries` failures, retry them with `_cluster/reroute?retry_failed=true`.

On a hosted account none of this applies: keyword fields don't take the analyzer there, so tables stay readable by older builds.

Indices whose `keyword` fields were all declared before the upgrade keep their tables as they are, and terms aggregations on them run as before.

**Snapshot policies fail after the upgrade.** A snapshot that would include an Infino-backed index is refused (see Snapshots under [What is supported](#what-is-supported)). New indices are Infino-backed by default, and so are other plugins' own indices, so every snapshot policy (snapshot management, or an ISM `snapshot` action) that names `*`, `_all` or no indices fails after the upgrade, and snapshot management only logs the failure. Before upgrading, change such policies to leave out the Infino-backed indices (`"indices": "*,-.*,-my-index"`) or to list the indices they snapshot.

#### Upgrading a cluster that holds shard-mode indices

Earlier releases created new indices in shard mode; this one creates them in proxy mode. If the cluster creates indices as it runs (a daily index, a rollover's new backing index, a data stream), add this line to each node's `opensearch.yml` as you upgrade it, before the node starts on this release:

```yaml
infino.index.mode: shard
```

Without it, new indices come up in proxy mode beside the old shard-mode ones under the same pattern, alias or data stream, and a search over both is refused. Existing indices keep their mode either way. Don't add the line to a node still on an earlier release: that release does not know the setting, and the node does not start.

Without the line, also send the bulks that create new indices to nodes already on this release until every node is upgraded. A node on an earlier release sends a bulk with an ingest pipeline to a missing index down the shard path, the upgraded cluster manager creates the index in proxy mode, and its documents land where no search finds them. Set `infino.index.default_enabled` the same on every node for the same reason.

## Hosted account and stateless nodes

With an Infino account, the tables live on the hosted service. It runs the engine, compacts the tables, and serves Infino's own SQL and search APIs over the same data. The account stores the tables in an Infino bucket or in your own bucket, with customer-managed encryption keys (CMEK) supported. The node holds no table data.

[Getting started](docs/getting-started.md) walks through it end to end on the Docker node: an account, data loaded and searched, and a new node with an empty data volume bringing every index back. This section is the reference.

The account is node configuration, read at startup:

```yaml
# opensearch.yml
infino.platform.url: https://host
infino.platform.database: logs        # optional: the cluster's name when unset
```

```bash
bin/opensearch-keystore add infino.platform.api_key    # or INFINO_API_KEY in the node's environment
```

**Getting an account.** Start the node without these settings and ask for a trial account. Sending `"accept": true` accepts Infino's [Terms of Service](https://www.infino.ai/terms), and from then on every document the cluster writes is sent to the hosted service:

```bash
curl -XPOST localhost:9200/_plugins/_infino/account/trial -H 'Content-Type: application/json' -d '{"accept": true}'
```

An account is created only when the request says `"accept": true`. The trial creates an account with starting credit, with no email, password or card. It registers one database, named after the cluster (or `database` in the body), and answers with the key, exactly once, along with the configuration lines above. The node uses the account from then on, and those lines keep it after a restart. If the service gives out no trial accounts, it answers 501; if the cluster's address has already had one, it answers 409. Either way the response names the next step ([errors](docs/getting-started.md#7-limits-and-errors)). `infino.platform.default_url` names the service a trial is asked from.

| Request | |
|---|---|
| `GET /_plugins/_infino/account` | What the tables are served from |
| `POST /_plugins/_infino/account/trial` | Create a trial account (`{"accept": true}`) |
| `PUT /_plugins/_infino/account` | Use an account you have: `{"api_key": "..."}`, with optional `platform` (`infino.platform.default_url` when unset) and `database` (the cluster's name when unset). The key is tried once first, so a wrong key fails here. |
| `DELETE /_plugins/_infino/account` | Stop using the account on this node; the tables stay on the service |
| `GET /_plugins/_infino/account/indices` | What would come back on a fresh cluster (`?name=<index>` for one) |
| `POST /_plugins/_infino/account/indices` | Bring it back now: the cluster state a loader registered (templates, pipelines, scripts, settings, users and roles), then every index the cluster lacks (`?name=<index>` for one) |

**Limits.** The service enforces the account's limits. Out of credit, it refuses a write with a message naming the console where billing is added, and the bulk fails with that status and message. A write at the row or vector limit is answered 429 (see *A hosted account at its limit*). An account at its row limit is still searched: an index whose table could not be created reads as empty, and a field added to a mapping since the limit was reached reads as one no document has. A collapse, a script or a hybrid search on such a field is refused, and one SQL statement over such an index and others is answered 429. A bulk's deletes are taken, and its other items are answered 429. A new index's shards start, and its table is created by the first write once rows have been deleted.

**Stateless nodes.** Nothing a node needs lives only in the cluster. A registry kept beside the tables holds one row per index: its settings, mapping and aliases, written by the elected cluster manager as the index changes and deleted with it. A node with an empty data directory boots, reads the registry, and creates every index it names. The tables are named by the index, so the rows are there before the first request. Cluster state is a cache of the registry, rebuilt at boot. The same holds for a `file://` or bucket URI of the node's own. A recreated shard-mode index then rebuilds its own record of each id from the table, which takes a few seconds per hundred thousand documents. Meanwhile a search of it that returns hits answers 503 with a `Retry-After` header, on every copy, and a search over several shards fails whole rather than answering from the shards that are done; `_count`, `size: 0` searches and aggregations read the table and answer in full throughout. A row the rebuild cannot recreate (a source the mapping now refuses, say) is logged as an error and does not hold searches back: it is missing from hits, a write of its id still replaces its row, and the index walks the table again each time its primary starts until no row is left out.

The security plugin's index is Infino-backed too, so its roles, users and password hashes live in a table under the same credentials as the data, and a fresh node reads them from there without a `securityadmin` run. To keep that index in Lucene instead, put an index template on `.opendistro_security` with `index.infino.enabled: false`; such a node then needs `securityadmin` (or the demo initialization) after a restart with an empty data directory. Dashboards' saved objects come back the same way.

## A database per tenant

An index can keep its table in a database of its own, apart from the node's: set `index.infino.database` when the index is created, from an index template on each tenant's index pattern, say. Each database is a catalog of its own, opened on a connection of its own, so its rows are kept apart below the plugin, not only by the rules the plugin applies to each request. Naming a database chooses whose storage and memory an index's rows take, so with the security plugin a create, rollover or template that sets `index.infino.database` asks the caller for the right to manage the cluster, as one that sets `index.infino.table` does.

- **On the node's own storage**, a database is storage of its own: set `infino.databases.<name>.uri` on every node to a `file://`, `s3://` or `gs://` URI other than `infino.uri`, which every node can reach, as it can `infino.uri`. The database's files can then sit under a bucket policy, role and encryption key of their own, and removing the tenant is removing that storage. A URI of the hosted service, one that is the node's own `infino.uri` or lies within or around it, one that is another database's or lies within or around it (paths compared after normalizing, so a trailing `/` makes no difference), and two database names that differ only in case, fail the node's start.
- **On the hosted service**, a database is the one of that name on the node's account, and the node takes only the databases it is configured with: add `infino.databases.<name>.api_key` to the keystore of every node, with a key of the database's own. An index naming a database the node is not configured with is refused, so it reaches only the databases the operator listed, not every one the account's key reaches. The service limits a key to the databases whose names match the key's database pattern, and refuses (403) any request naming another, so a key minted for that database alone keeps it apart at the service, not only in the plugin.

Each database's connection has a cache directory of its own, `<infino.cache.dir>-databases/<name>`, since two storages may hold files under the same paths, and a memory budget of its own: `infino.databases.<name>.memory_budget`, or, unset, an even share of `infino.connection.memory_budget` among the node's own connection and each database's. The node's own connection keeps what the databases leave, so the budgets together never pass the node's, and a database that runs out of room is answered 429 without taking memory from the others. While the node's budget is bounded, each connection's budget, set or shared, is at least `512mb`, within which the engine still builds a full commit: a database's `memory_budget` of `0` or under `512mb`, an even share under it, or budgets that leave the node's own connection less fail the node's start. The 1 GB default floor shares out among the node's own connection and one database; with more, raise `infino.connection.memory_budget` or set each database's budget. Every configured database takes its share at start, whether or not an index uses it.

Only a proxy-mode index takes a database, since in proxy mode the node keeps none of the index's documents. An index that names a database is created in proxy mode when its settings and templates name no mode, and one that asks for shard mode is refused. A new index that names a database the node cannot open (on the node's own storage, one with no URI; on the hosted service, one the node is not configured with, or the account's own database) is refused with a 400 that names the setting. An index in a database is not shrunk, split or cloned, and no resize names a database: create a new index in the database and reindex into it.

A search, count, get, update or bulk reads and writes each index in its own database, so a search over indices of several databases merges each index's answer as over any several indices. One SQL statement runs in one database: a statement on the [SQL route](#sql) over indices of two databases is refused with a 400, as is an aggregation that reads the rows of several indices in one statement (an exact `cardinality` or `percentiles` over several indices).

The registry keeps each index's database, so a cluster brought back from it needs the same `infino.databases` configured, or refuses to create the index again; a node of a release from before databases would create the index in the node's own database instead, without its rows.

A database keeps the tables apart: each index's documents and rows. The rest is still shared by every tenant on the cluster: the cluster state with each index's name, mapping and settings, the registry of indices (in the node's own database), the JVM, its heap and thread pools, and the plugin's handling of each request. Who may read which index is still the security plugin's to decide, by index permissions and document rules.

## Settings

None of the settings has to change for a default run: each has a default that works as it is, and the quick start and the [getting-started guide](docs/getting-started.md) don't ask you to set any. [Configuration](docs/configuration.md) lists every index setting, node setting and JVM property, and covers [attaching an index to an existing table](docs/configuration.md#attaching-to-an-existing-table) and [limits for very large tables](docs/configuration.md#very-large-tables).

## SQL

`POST /_plugins/_infino/sql` runs one read-only SQL statement over Infino-backed indices:

```bash
curl -XPOST localhost:9200/_plugins/_infino/sql -H 'Content-Type: application/json' -d '{
  "query": "SELECT service, count(*) AS n FROM errors GROUP BY service ORDER BY n DESC"}'
```

`errors` is the index the [guide](docs/getting-started.md#sql) makes. The answer is `{"schema": [{"name", "type"}], "rows": [...]}`. A statement names indices (an index, an alias, or a pattern in quotes), never tables. The security plugin authorizes the caller for each index as it would for a search, and the statement sees each index as the caller does: hidden fields left out, masked fields masked, and only the rows the caller's document rules and filtering aliases allow. System indices are refused.

An index with `index.infino.edges: true` holds a graph's edges: each document is one edge, `{src_table, src_id, dst_table, dst_id}`, naming two rows by the `_table` and `_id` a SQL read gives each row. `graph_walk` and `graph_rank` walk the edges; each compaction (and, in shard mode, a force merge) builds the index they read. A walk returns the rows of its table as the caller may read them, but follows every edge and starts from every seed it is given, since the engine's walk takes no predicate to keep it to the rows the caller may read. So its edge index and its seed index must each be one the caller reads whole, under no document, field or masking rule and no filtering alias; otherwise the statement is refused.

## The Infino Cloud API

`/_plugins/_infino/v1/<op>/<database>` takes the requests Infino Cloud's `/v1/<op>/<database>` takes and answers them the same way, with each index the caller may read as a table. A client built for the hosted API, such as an agent's tools, can point at the cluster instead: it sends the cluster's credentials rather than an Infino key, and reads only what the caller's roles allow. The database segment is part of the hosted API's URL shape; here the tables are the cluster's indices whatever it names.

```bash
curl -XPOST localhost:9200/_plugins/_infino/v1/bm25_search/logs -H 'Content-Type: application/json' -d '{
  "table_name": "errors", "field_name": "message", "query": "disk full", "k": 10, "mode": "Or",
  "projection": ["service", "message"]}'
```

Security works the same way as for SQL: a caller sees through any of these calls only what a SQL read would show it. Each call names the indices it reads (its `table_name`, its `tables`, a `page`'s `table`, the indices its statement reads, the table its `validate` check names), and the security plugin authorizes the caller for each one as it would for a search. The plugin then holds what comes back to the caller's rules for each index, the same document rules, field rules, masks and filtering aliases a SQL read is held to, over any number of indices and shards. A call that names no index (`list_tables`) reads every Infino-backed index the security plugin allows. When a caller may read only some indices, that requires the security plugin's `do_not_fail_on_forbidden`, just as a search over `*` does.

- **Answered by the plugin on any node:** `list_tables`, `schema`, `query_sql`, `count`, `bm25_search`, `token_match`, `exact_match`, `vector_search` and `hybrid_search`. They run as SQL over the caller's views. `schema` describes each column as the service does (`name`, `type`, `nullable`); a text field the full-text searches match also carries `"full_text": true`, since an index's `text` and `keyword` fields are stored as the same type.
- **Answered with the service, on a node on Infino Cloud:** the context calls (`table_card`, `join_keys`, `find`, `validate`, `cite`, `graph_expand`, `graph_facts`, `sub_agent`, `page`), and a search or statement that asks for something only the service has (`rerank`, a `validate` check, a query the service embeds, BM25's `k1` and `b`, a filter on a vector search, a hybrid search in `And` mode). The plugin calls the hosted database the call's indices are in itself. The service is not changed for any of this.
  - When the caller reads every index the call names under no rule, each as one table, the call goes to the service as it came, each index named by its table, and the answer comes back with each table named by its index where the answer names a table (never inside the rows). A statement goes with each index it reads replaced by the caller's view of it, as a read on the plugin runs it, so a name is read as an index wherever the engine would read it as a table. A search with a `validate` check goes as the statement it is, since the service checks the result of a statement.
  - Otherwise the plugin holds the answer to the caller's rules:
    - `table_card` is built of what holds over the caller's view: the columns the caller may read, with their type and index role, their counts, distinct values, range, longest text and common values, the table's row count, its prose column and its sample rows, each read again over the view. Everything else on the service's card (descriptions, formats, synonyms, references, a value's meaning, kinds and prefixes, what the table is about, the joins, the graph, the enrichment) was written over the whole table and is left out.
    - `join_keys` keeps the joins whose columns the caller may read on both sides, and counts each one's inclusion and coverage again over the caller's views.
    - `find` cuts the rows the engine's search finds in the caller's view into lines the way the service does, with the same totals, groups, line bases, excerpts and limit. It is answered so on a node with storage of its own too.
    - A rerank or a check of a statement or search sends the service the statement over the caller's views, so the service reads only what they give. A check's verdict, and `validate`'s, keep what holds over the caller's view: the question's anchors and the result's row count, the anchors absent from the view's column, counted again there, and whether the result stands, decided again on them. The service's wording of the verdict is left out. A search with the service's own options (`query_text`, `vector_text`, `k1`, `b`, a vector filter, `And` hybrid) reads the tables itself, so it is refused over an index read under a rule.
    - `cite` and `page` read the tables themselves, so they are refused over an index read under a rule.
  - `graph_expand`, `graph_facts` and `sub_agent` may answer from any table of the database, so they are served only to a caller who may manage the cluster (`cluster:admin/reroute`) and who reads every table of the database under no rule, each as the table of an index the caller was authorized for. A database holding any other table (one of a closed or hidden index, a table no index is served from) refuses them, as does one whose tables cannot be listed. The registry of the cluster's indices is not counted: it holds the indices' names and settings, which a caller who may manage the cluster reads already.
  - A field masked by a rule SQL cannot compute, such as the security plugin's default salted BLAKE2b, is left out of what reaches the service, as a hidden field is.

An index kept in a database of its own (`index.infino.database`, above) is read through that database: a call reads the indices of one database, through its connection, and a call answered with the service goes to that database on the node's service, with its own key when it has one. A call over indices of two databases is refused with a 400, as one statement over them is, and so are `graph_expand`, `graph_facts` and `sub_agent` while the indices the caller reads span databases. `list_tables` reads no table, so it lists the indices of every database.

A call that would write (`append`, `delete`, `create_table`, `drop_table`, `hydrate`) is not served here, and neither are the service's `exemplars`, `recall` and `fetch`. An index is written through the bulk API. These roles hold over this route only: a client that calls Infino Cloud directly with the database's key reads as the key allows.

## What is supported

**Queries:** `match_all`, `term`, `terms`, `range` (numbers and dates, with date math and time zones), `exists`, `prefix`, `wildcard`, `regexp`, `ids`, `match`, `fuzzy` (on a text field, a value of one lowercase word; stock reads the value as written, so one the field's analyzer would change is refused, as is a `boost` where the query scores), `match_phrase` (with `slop`, Lucene's sloppy phrase: the words may sit apart or, from a slop of 2, in another order, scored as stock scores them; refused with a slop on a text field some documents give several values), `match_phrase_prefix` (on text fields, with words of ASCII letters and digits, which may hold `_` and the `.` `'` `:` `,` `;` Lucene's standard tokenizer keeps inside a word, as in `filebeat-7.10` or `o'reilly`; a word with any other character, a `slop` over several words or an `analyzer` other than `standard` is refused, and the last word reads every word that starts with it, not only the first `max_expansions`; see below for where it differs from stock), `multi_match`, `minimum_should_match` on `match` and on `multi_match` of type `best_fields` or `most_fields` (it counts the words the standard analyzer makes of the query on each text field, as stock does, from the token index; a one-word query, or a keyword, number or date field, is one term the count leaves alone, so a document also matches on that field's whole value (one that matches only there, but holds fewer of the words than the count asks in a text field, also scores those words' BM25, where stock scores it 1); a word other than ASCII letters and digits, as in `don't` or `café`, a field mapped with an analyzer other than `standard` (a pattern, `stop` or `english` one), a query `analyzer` other than `standard`, or `cross_fields` over several text fields is refused with a 400, unless the count asks for at most one word, which changes nothing; with `fuzziness`, a count of two or more is refused too, unless it asks for every word), `query_string` (Lucene's classic syntax; a quoted phrase matches within its own `~N`, or else within `phrase_slop`, as `match_phrase` does within its `slop`; a `phrase_slop` with type `phrase` or `phrase_prefix` is refused), `simple_query_string` (its own syntax, read by Lucene's simple parser with the query's `flags`; a quoted phrase matches within its `~N`; see below for where it differs from stock), `bool` (with `minimum_should_match`), `nested` (see below), `script` (an expression subset of Painless), `infino_knn`, `infino_hybrid`, and the k-NN plugin's `knn`. A field named `x.keyword` reads the string column `x` by its whole value. A `match` or `multi_match` with `fuzziness`, a `fuzzy` query, and a `word~N` in `query_string` or `simple_query_string`, finds the words of a text field within the edits stock gives each: `AUTO` none for a word of one or two characters, one for three to five and two past that, a number that many, at most 2. A word whose edits are at least half its length (`fuzziness: 2` on `disk`, `1` on `ab`) is refused: stock also matches, with a score of 0, terms as many edits away as the shorter word is long, which the table leaves out; `AUTO` never asks that many. A fuzzy term on a keyword field, a `prefix_length` other than 0, a `max_expansions` other than 50, `fuzzy_transpositions: false` and a `fuzzy_rewrite` are refused; so is a request read by its score where the fuzzy terms cannot be scored as stock sums them (a required fuzzy term beside other clauses under OR, or beside a phrase), while the same request sorted by a field is served.

Where `match_phrase_prefix` differs from stock:

- The query and the field's values are read with the standard analyzer, whatever `analyzer` or `search_analyzer` the field is mapped with. On a field mapped with `whitespace`, `logs-` reads as `logs` and also matches `Logstash pipeline`, where stock matches only a word that starts with `logs-`.
- The words never match across two values of an array, as with the default `position_increment_gap` of 100. The mapping's `position_increment_gap` is not read, so with a gap of 0, `dash bo` does not match `["my dash", "board games"]`, where stock does.
- Some hits are missed where Lucene starts a word and the table cannot tell: a word written right after a Chinese, Japanese or Thai letter with no space between (`漢dash`), right after a soft hyphen, a zero-width joiner or a combining mark that follows a space, or a number right after a letter outside ASCII and a `.`, `'` or `,` (`é.10`). Stock finds these hits. The table reads such a place as inside a word, so it misses them rather than adding hits elsewhere.

On a `double` field `-0.0` and `0.0` are one value, in queries and in aggregations. Stock keeps them apart.

Where `term`, `terms`, `prefix`, `wildcard`, `regexp` and `simple_query_string` differ from stock:

- A text field is read as if its analyzer lowercases, whatever `analyzer` the field is mapped with. Without `case_insensitive`, a `prefix` or `wildcard` value with an uppercase letter matches nothing on a text field. On a field mapped with `whitespace`, `{"prefix": {"w": "Logs"}}` does not match `Logstash pipeline`, where stock does.
- A `simple_query_string` clause with no word in it, such as `#`, adds nothing on a text field, as the standard analyzer reads it. On a keyword field it is matched as the whole value, as in stock. On a text field mapped with `whitespace`, stock matches `#` as a word, and the table does not.
- On a text field indexed with the `standard` analyzer, `term`, `terms`, `prefix`, `wildcard` and `regexp` match one word of the text, as stock matches them against the field's terms: `term` `web-03` matches nothing, and `prefix` `goo` does not match `www.google.com`. The words are read with the standard analyzer's rules for ASCII text, which differ from stock in a few places:
  - `*`, `?` and a repeated regexp `.` (`.*`) may match a `.` `'` `:` `,` `;` inside a word, so `error*timeout` matches `error,timeout`, `f*r` matches `foo;bar` and `a*.b` matches `a1.b`. Any of them, and a single regexp `.`, may match a character past ASCII, so `foo.bar` matches `foo bar` with a non-breaking space between, or `foo—bar`. Stock matches none of these.
  - Where a pattern starts or ends with a wildcard, a class, a group or an alternation, a `.` `'` `:` `,` `;` at that end is read as splitting two words, so `[a-z]+` also matches `it` in `it's`, where stock does not. Such a pattern never misses a word stock finds next to one of them, such as `(bob|alice)` in `user=bob,role=admin`.
  - Letters past ASCII are read as letters, so a pattern on Chinese, Japanese or Thai text, where stock makes each letter a word, can find fewer documents than stock.
  - The text is lowercased by full Unicode rules, and Lucene's terms one code point at a time, so `regexp` `οδοσ` on `ΟΔΟΣ` (final sigma) and `prefix` `ist` on `İstanbul` match on stock and not here.
  - A `regexp` with an optional operator its `flags` turn on (`<1-5>`, `@`, `&`, `#`, `~` under `COMPLEMENT`, and a quoted `"..."`) is refused with a 400, where stock reads it. With the operator's flag off it is a literal character, which no word holds, so it matches nothing, as on stock.
- On a text field mapped with another analyzer (`whitespace`, `keyword` or a custom one), these queries read the field's raw text instead, without regard to case: a pattern starts and ends at a word boundary, and a `term` matches its words as a `match` would. So a few characters the standard analyzer drops or splits on still match: a `prefix` of `a.` matches `a. bc`, and a `wildcard` of `a?b` matches `a-b`.
- Under OR, a `simple_query_string` such as `disk -full` is not ranked: every hit scores 1.0. Stock scores the documents with `disk` and without `full` first. So with the default `size`, the top hits can all be documents that only match `-full` (have no `full`) and do not hold `disk`.

A `nested` query (Dashboards' `has_reference` on saved objects' `references` is one) matches a document only when one entry of the array holds every clause, as stock does. The table flattens an array of objects into a column per member field, which loses which values share an entry, so the columns only narrow the documents to those that may match; each of those is then checked entry by entry from its source. Inside a nested query, `term`, `terms`, `match`, `range` and `exists` on keyword, numeric and boolean fields are served, combined by `bool` or a deeper `nested` query. A text or date field, any other clause, `inner_hits`, or a query that leaves more than 10,000 documents to check (`-Dinfino.nested.candidates.max`) is refused with a 400 that names it. The entries are read from the document as it was indexed, whatever the mapping's `_source` says, so a nested query is served on an index with `_source` disabled or with the path excluded from it. A nested query scores as stock scores it: each matching entry scores as its query does on it, and the entries' scores are read by `score_mode` (`avg` by default), times the query's `boost` (see Scoring).

**Scoring:** a `bool` scores as stock sums its clauses. The BM25 of one text clause (a `match`, `match_phrase` or `fuzzy` on a text field) counts on the hits it matches, in `must` or in `should`. A `terms`, `range`, `exists`, `ids`, `prefix`, `wildcard`, `regexp` or `match_all`, and a `term`, `match` or `match_phrase` on any other field but a text one, adds its `boost` (1.0 by default) on the hits it matches, as stock's constant-score queries do. A `term`, `match` or `match_phrase` on a boolean field, or on a keyword field with `use_similarity`, adds its BM25, as stock scores it: such a field has no norms, so every hit it matches scores `boost × idf / 2.2`, with the idf counted over the table's documents that hold the field. A `nested` clause adds its entries' score. These hold in `must` and in `should` alike. A `multi_match` over several text fields that is the one text clause, in `must` or alone, scores as stock's: `best_fields` and `phrase` by the best field's BM25, `most_fields` (or a `tie_breaker` of 1) by the sum of the fields', each times its weight, the field's boost times the query's `boost`. The fields are weighed as stock resolves them. A field pattern (`ti*`) reaches every field it matches at the pattern's boost, and a field that two of the names or patterns reach weighs the product of their boosts (`["title^2", "ti*^3"]` weighs `title` 6). A field and an alias of it named apart (`["title^2", "t^3"]`) are two fields that read one column, combined as the type combines fields: `title` weighs 3 under `best_fields` and 5 under `most_fields`. A pattern that matches both a field and its alias weighs the field by the pattern's boost twice (`t*^2` weighs `title` 4). With no `fields` the index's default fields (`index.query.default_field`) are read, as in stock. A field weighing 0 (`title^0`) adds 0: the other fields rank the hits, and a hit that only it matches scores 0, after them; one other text field then ranks alone, whatever the `tie_breaker` or `operator`. A `multi_match` over one text field and keyword, number, date or boolean fields, with no boost (such as `ti*` reaching `title` and its keyword multi-field `title.keyword`), scores the text field's BM25 and 1 for each other field the value matches: the greater of them (`best_fields`) or their sum (`most_fields`). A `match`, `match_phrase`, `fuzzy`, `multi_match`, `query_string` or `simple_query_string` with `boost: 0`, or a `multi_match` whose every field weighs 0 once its fields are resolved (`["*^0", "body"]`, or `title^0` beside a field the mapping does not have), scores 0 on every hit it matches, as stock's does, and so does a `terms`, `range`, `exists`, `ids` or `match_all` with `boost: 0`. Such a clause in `should` adds 0. A `multi_match` of type `cross_fields` over several text fields (with no `fields`, the index's default ones, every field unless `index.query.default_field` says otherwise: so on an index with two or more text fields), or one with a `tie_breaker` between 0 and 1 over several text fields that weigh more than 0, is refused with a 400 where it would rank the hits (the query itself, or the one scoring clause in `must`) and the request reads them by score (no sort, a `_score` sort or `track_scores`), since the table scores neither. Sorted by a field or by `_doc` (a scroll, `_delete_by_query`), in a `_count` or `size: 0` request, or wrapped in `filter`, it is served. Elsewhere it is served as any `multi_match` over several fields is there, except `cross_fields` with `operator: and`, which matches other hits and is refused everywhere. A `filter` or `must_not` clause adds nothing. When `should` or `nested` clauses reorder the hits, hits that tie on score come in the order they were written. A page ranked by a text clause alone keeps its ties in the order the engine's ranked search returns them. A request sorted by `_doc` first is not reordered by its other clauses' scores: with no text clause its hits come in the order they were written, as stock's do. A request sorted by `_score` ascending first, with no text clause, gets its least scores first, as stock's does. Where the score differs from stock:

- Only one text clause is scored. A second text clause in `must`, or a text clause in `should` beside one in `must`, adds nothing to the score. With no text clause in `must`, two text clauses in `should`, or any `should` or `must` clause the table does not score (a `term` on a text field, a `match_phrase_prefix`, a `multi_match` over several fields in `should` or beside another text clause; one that gives a keyword, number, date or boolean field a weight above 0 beside two or more text fields that weigh more than 0 (`fields: ["title", "body", "tag"]`, or `*` on an index that maps such a field), beside text fields that all weigh 0, or beside one text field when the query or a field has a boost other than 1, as when a pattern reaches a keyword multi-field: on a dynamically mapped index `ti*^2` reaches `title.keyword` beside `title`, while `ti*` and `ti*^0` rank; one with `minimum_should_match` or `analyzer`; one of type `most_fields` with `operator: and` over two or more text fields that weigh more than 0, a `query_string`, a `bool` inside it), leave every hit the same score: 1.0, or what the `must` clauses above add. So does a `constant_score` clause in `should`, a `term` on a boolean or `use_similarity` keyword field that some document gives several values, and a `nested` clause whose entries such a `term` scores.
- A text clause in `filter` scores its BM25, where stock scores it 0. A `bool` of `filter` clauses alone scores every hit 1.0, where stock scores 0.
- A `boost` on a `bool`, or a `boost` above 0 on a text clause other than a `multi_match` that ranks over its fields (above), is not applied. A `boost` of 0 is: the clause scores 0. A `fuzzy` query with any other `boost` than 0 or 1 is refused with a 400 instead. In `filter` or `must_not` it scores nothing, so it is served; in a `should` beside a `must` or `filter` clause it leaves every hit the same score, as any clause the table does not score does (above).
- Sorted by `_doc` first, a page with a text clause is still ranked by that clause's BM25, where stock returns it in index order.
- Sorted by `_score` ascending first, a page with a text clause is scored as if sorted by `_doc` (above): a text clause in `must` ranks it by BM25, greatest first, where stock returns the least scores first.
- When the scoring clauses' scores can sum to more than 64 different values, or the query holds a clause the engine applies after ranking (on a field some document gives several values, or a text clause on a second field), the hits the text clause matches are chosen from its 10,000 best by BM25, so a hit past them that the other clauses lift can be missed.
- Under `collapse`, `should` clauses and `nested` clauses add nothing to the score, and a text clause in `should` is not scored: with no text clause in `must`, every hit scores the same, 1.0 or what the `must` clauses above add.

**Search:** sorting by fields, with `missing` as `_last` (the default), `_first` or a value; `from` and `size` up to `index.max_result_window`; `search_after`, `post_filter`, `collapse` and scroll; `_source` includes and excludes; exact `hits.total`. A hit, a `get` and an `mget` carry `_source` as the mapping's `_source` keeps it, as stock does: none when it is disabled, and only what its `includes` and `excludes` keep (the table still holds the document as it was indexed). A search that filters `_source` on an index whose mapping disables it is refused with a 400, as stock refuses it. The `fields` API reads the source as the mapping keeps it, so it leaves out what the mapping excludes, and asking for `fields` on an index whose mapping disables `_source` is refused with stock's 400; `docvalue_fields` read the document as it was indexed, as stock's doc values hold every field. As in stock, only a hit the response carries is refused, so a page past that index's hits is answered and the total counts them. When one index of a search over several refuses it this way, stock and shard mode fail only that index's shards and answer from the rest; proxy mode answers the search as one, so the whole search fails with the 400 when the page carries a hit of that index. One difference from stock: a page that continues from a hit's sort values (`search_after` or a scroll) reads a numeric value equal to the one a missing row hands back on that side (the least or greatest long, or an infinity) as missing, so on a sort with no `missing` value it skips the remaining rows that really hold that value. Matching stock would mean ordering every numeric sort by its value or the stand-in, which gives up the engine's range-index top-k. A search over several Infino-backed indices merges their pages by sort values or score and reduces their aggregations together, under `search.max_buckets`. A merge that has to compare one index's text with another's number is refused with a 400, where stock fails with a 500. A row missing a number and one that holds the least or greatest value tie in that merge, so when the next sort decides between them, pages read with `from` can show one of the two twice and leave the other out. `get` and `mget` read the table too.

**Aggregations:** `value_count`, `sum`, `avg`, `min`, `max`, `stats`, `cardinality` (counted exactly; past 3,072 values the answer can be off by up to 0.6%, as OpenSearch carries it as a sketch), `percentiles` and `percentile_ranks` (t-digest or HDR); `terms` over string, boolean, numeric and date columns, with `size`, `min_doc_count` and `include`/`exclude` (arrays of exact values, and regular expressions on keyword fields; not partitions), ordered by count, key or a sibling metric (one value of a `stats`, such as `name.avg`); `date_histogram` (fixed or calendar intervals, time zone, a fixed offset, `min_doc_count`, numeric `extended_bounds`) and `histogram` (interval and offset), each ordered by count, key or one of its sub-aggregations; `filters` (with `other_bucket`); `range`; `date_range`; `composite`; `top_hits`; `significant_terms`; bucket aggregations nested to any depth; pipeline aggregations. One difference from stock: HDR percentiles over an index's shards are one histogram, so a negative value fails the whole search with the histogram's error, where stock fails only the shard that holds it and answers from the others. On a one-shard index the two are the same. Another: in a zone whose clocks jump a whole hour from a time that is not on the hour (Pacific/Chatham at 02:45, America/St_Johns at 00:01 before 2011), a calendar `hour` bucket near the change matches stock only for the newest three changes in the time span the histogram's `extended_bounds` give (in epoch milliseconds, as Dashboards sends them), not for `hard_bounds` alone, a range query with no bounds, or a `composite` source. Elsewhere the dates in the first part of an hour after the change can get another hour's key. The same holds for a `fixed_interval` bucket that would start in the time the clocks skip (`1h` in Pacific/Chatham, `40m` in America/New_York), and an aggregation under such a bucket can miss those dates. A third: over several indices or shards, `terms` with `min_doc_count: 0` under another aggregation's buckets (those of a filter or `missing` aside) is refused when a `cardinality`, `percentiles` or `percentile_ranks` is in the same aggregation tree.

**Vector search.** `knn_vector` is the k-NN plugin's own mapping type, so an index with vectors runs beside the k-NN plugin, and its `knn` query is answered from the table just as it would be on a Lucene index:

```json
{"query": {"knn": {"<field>": {"vector": [...], "k": 10, "filter": {...}}}}}
```

- **Results.** The engine returns the k nearest documents, and the page is a window over them.
- **Filters.** A `filter` is applied before the k nearest are picked, as the k-NN plugin's filtered search does. When too few of the nearest documents match, the engine searches within exactly the documents the filter keeps. A filter takes the term-level queries above; a full-text query inside one is refused.
- **Document-level security.** A user's document rules, and the filter of an alias the search reads through, narrow the search as a `filter` does, for `knn`, `infino_knn` and `infino_hybrid` alike: the k nearest are picked from the documents the user may read, never cut from the k nearest of every document, so a rule that hides the nearest documents does not leave the user fewer hits. Stock, under the security plugin's default document-rule mode, applies the rule to the k nearest the k-NN plugin found, so it can return fewer than k. A rule that matches text is refused with a vector query, as a full-text query inside a `filter` is.
- **Scoring.** Hits are scored as the k-NN plugin scores them for the field's `space_type`: `l2`, `innerproduct` or `cosinesimil`. Any other space type is refused. A vector field mapped without one is `l2`, as in the k-NN plugin.
- **Dimensions.** A `knn_vector` field holds 16 to 4,096 dimensions, the engine's range. A mapping with a vector field outside it is refused with a 400 that names the field and the range: at index creation (from a template too), on a data stream's creation or a rollover, on a mapping update, and on a template put that turns Infino on. Stock takes any dimension the k-NN plugin does. An index that got such a field before this check keeps it, opens, and takes settings updates.
- **Every document has the vectors its index was made with.** A document that gives no value (the field left out, or null) for a `knn_vector` field mapped when the index was created is refused with a 400 before it is acknowledged, on index, bulk and update, in both modes. Stock stores such a document. A `knn_vector` field added later, by a mapping update or a dynamic template, holds documents without a vector, as stock does.
- **Where `knn` goes.** `knn` is the whole query, not a clause inside `bool`.
- **Refused, with the parameter named:** radial search (`max_distance`, `min_score`), `method_parameters`, `rescore`, `expand_nested_docs`, `ignore_unmapped`, a boost or query name. With a `knn` query, aggregations, field sorts, `post_filter`, `collapse`, `search_after` and scroll are refused too.

**IP fields:** a `range`, a sort and a `terms` key order on an `ip` field compare addresses as stock does: as numbers, an IPv4 address as its IPv4-mapped IPv6 address, and a hit or bucket shows the address as stock prints it. A `terms` bucket groups by the spelling the column keeps (see the `ip` row above), so a row an earlier release wrote in another spelling is a bucket of its own until the index is reindexed. A `composite` terms source on an `ip` field groups and pages by address. Two shapes are refused with a 400: a sort on an `ip` field that some documents give several values, and a `missing` address on such a sort (`_first` and `_last` are served).

**Analyzers:** a `text` field is indexed with the engine's `standard` analyzer, whatever built-in analyzer the mapping names, with two exceptions, and a `custom` analyzer the table cannot index as stock does is refused (see the end of this note). First, a field indexed and searched with OpenSearch's default pattern analyzer is indexed with the engine's `pattern` analyzer, which gives the same tokens and positions as Lucene's. That analyzer is the built-in `pattern` analyzer, a `pattern` analyzer with its defaults (`pattern` `\W+`, no `flags`, `lowercase` true, no stopwords), or a `custom` analyzer whose tokenizer is the built-in `pattern` tokenizer (or one declared with its defaults) and whose only filter is `lowercase`. So `www.Example.com` is `www`, `example` and `com`, and `match`, `match_phrase`, `query_string`, `simple_query_string`, `multi_match`, `term`, `prefix`, `wildcard` and `regexp` on such a field give stock's hits. Any other pattern setting is refused with a 400 that names the field and the setting: another `pattern`, `flags`, `lowercase: false`, stopwords, a tokenizer `group`, other filters or a char filter, a field indexed and searched with different analyzers where one is a pattern analyzer, and a dynamic template that maps to one. It is refused at index creation (from a template too), on a data stream's creation or a rollover, on a mapping or settings update, and on a template put that turns Infino on; an index that got such a mapping another way (a snapshot restore) and has no table yet fails each write and search with that 400. A text multi-field with a pattern analyzer is created, and a query on it is refused, as for any text multi-field. On such a field, `match_phrase_prefix`, and a `match`, `match_phrase`, `multi_match`, `query_string` or `simple_query_string` that names an analyzer of its own other than the default pattern analyzer, are refused with a 400. Under `analyze_wildcard`, a `query_string` or `simple_query_string` prefix such as `www.goo*` is split as stock splits it (`www` and a token starting `goo`); read by its score such a prefix of several tokens is refused with a 400, and sorted by a field it is served. A value with a run of word characters longer than one term (32,766 bytes) is refused with stock's immense-term 400. The hosted service does not serve the pattern analyzer yet, so on a node connected to it such a mapping is refused with a 400.

Second, a field indexed and searched with a `custom` analyzer whose tokenizer is a `char_group` one on `whitespace`, `punctuation` and `symbol` (in any order, or any list that splits the same ASCII characters) with the default `max_token_length`, and whose only filter is `lowercase`, is indexed with the engine's `split_by_non_alpha` analyzer. It splits at every ASCII character outside `[A-Za-z0-9]`, `_` included, and lowercases, as that tokenizer does on ASCII text: `send_email` is `send` and `email`, so `match`, `match_phrase` (with a `slop` too), `multi_match`, `query_string` and `fuzzy` on one such word give stock's hits, and `regexp` `ord.*`, `prefix` `ord` and `wildcard` `*tion` match a word of the text by its start or end, as stock matches a term. The two differ in two ways. ASCII control characters other than white space, such as the ESC that starts a terminal's color code, split a word here and stay inside it on stock: `refused` followed by ESC and `[0m` is found by `match` `refused` here and not on stock. And the engine keeps non-ASCII punctuation, symbols and spaces inside a word, and lowercases only `A`-`Z` ([infino-ai/infino#1695](https://github.com/infino-ai/infino/issues/1695)). A `tokenize_on_chars` list that names a character outside ASCII is refused, since the table would not split there. On such a field `match_phrase_prefix`, and a query naming an analyzer of its own other than one like the field's, are refused with a 400.

**Breaking change:** a new index with any other `custom` analyzer is refused with a 400 that names the field and the analyzer: another tokenizer (`whitespace`), another `char_group` list, other filters (`asciifolding`, synonyms), a char filter, or a field indexed and searched with different analyzers where one of them is such an analyzer. Earlier releases created it and indexed the field with `standard`, so it gave other hits than stock with no error. It is refused at index creation (from a template, a data stream, a rollover and a `_reindex` into a new index too), on a mapping or settings update that brings such a field or dynamic template to an index, and for an index whose `default` analyzer is such a one while documents may add text fields to it. A `custom` analyzer with the `standard` tokenizer and only `lowercase` is the `standard` analyzer and is served. A built-in analyzer other than `pattern` (`whitespace`, `english`) is still served with the `standard` analyzer, on new indexes too. The hosted service serves neither the pattern nor the `split_by_non_alpha` analyzer yet.

An index created before this release keeps working as it did, with no change to make: each table records the analyzer its fields were indexed with, and a text field the table indexed with `standard` is written and searched so, whatever its mapping names. That holds for a field with the default pattern analyzer, a `char_group` analyzer or a `custom` analyzer that is now refused, for the fields its documents and dynamic templates add, and for a `char_group` or pattern field added to an index that already has one kept so. The node logs a warning that names the fields of the first two kinds. To get stock's words for them, reindex into a new index.

**copy_to:** a field that a `copy_to` fills holds the copied values beside its own, each read by the field's own mapping, for queries, aggregations, sorts and `docvalue_fields`, as stock indexes them. `docvalue_fields` gives what the table indexed when the document was written, so a mapping update that adds a `copy_to` later leaves older documents without the copy, as on stock. A mapping update that drops a target from a field's `copy_to` is refused when no other field copies into that target any longer: the target's column keeps the values copied before, and SQL would read them as the field's own. While another field still copies into it, the update is served. `_source` holds none of the copied values. The `fields` option reads a target as stock does: from the source, at the target's own path and at the path of each field that copies into it, each value read by the target's mapping (a keyword longer than its `ignore_above` left out, a number, boolean or ip target's values parsed by its type, a date target's printed in its format), and it gives nothing when any of those paths is missing from the document, not even the target's own value. SQL reads no such field: the table keeps its own values and the copied ones in one column, so `SELECT *` leaves the field out and a statement that names it fails, even where a document gives the field a value of its own. A phrase on a text field that some documents give several values (as a `copy_to` target often is) matches within one value, as stock's does, but its score counts the occurrences across the values as one run of words, so it can be higher than stock's. A `query_string` or `simple_query_string` that holds such a phrase among other clauses (`"brown fox" OR hello`) is served when sorted by a field, and refused when read by its score. A `match_phrase` with `slop` on such a field is refused: the table cannot keep a sloppy phrase's words within one value. For a phrase with a word outside ASCII letters and digits (`café`, `東京`), the table does not check where words start and end inside one value, so in rare cases it also returns a document that has the phrase only across two values.

**ignore_above:** `docvalue_fields`, `fields` and `top_hits` leave out a keyword value longer than its field's limit, by the limit the mapping has when the search runs. A limit lowered later therefore also hides longer values that older documents still have as doc values on stock, and a limit raised later shows values that stock never indexed. For a field masked for the user, `docvalue_fields` shows the mask of a value past the limit, where stock shows nothing.

**Not supported:** `fuzzy` on a field that is not a text field, `function_score` and geo queries; `suggest`; sliced search (sliced scroll, reindex or update by query); and a search across Infino-backed and other indices together. A request using any of these fails with a 400 that names the clause (`[infino] query not served by the table: ...`); it does not return an empty answer instead.

**Snapshots:** snapshot and restore of Infino-backed indices (shard and proxy mode) are not supported yet. Such an index keeps its documents in its table, which a snapshot does not hold, so a restore would bring the index back empty. A snapshot that would include one (named, through a wildcard or an alias, or because it names no indices or `_all`) is refused with a 400 that names the indices; leave them out to snapshot the rest. Other plugins' own indices are Infino-backed too when the plugin creates them without the setting (on the standard bundle, `.opensearch-sap-log-types-config` and `.plugins-ml-config`, for example), so leaving out only your own indices is refused again: leave out the dot-prefixed indices as well (`"indices": "*,-.*,-my-index"`, which also leaves out the dot-prefixed indices that are not Infino-backed), or list the indices to snapshot (`"indices": "orders,plain-logs-*"`). The 400 names up to 20 of them and counts the others; `GET _all/_settings/index.infino.enabled?expand_wildcards=all` lists every index, hidden ones included, with whether it is Infino-backed. A restore of such an index from an older snapshot is refused the same way. A restore whose snapshot cannot be read to check this (a repository read that fails) is refused with a 503; try it again. Since new indices are Infino-backed by default, a snapshot of the whole cluster is refused unless it leaves them out.

**Shrink, split and clone:** an Infino-backed index (shard and proxy mode) is not resized. A resize copies the index's Lucene files, which hold none of its documents, so the new index would come up empty; it is refused with a 400 that names the index. To change an index's number of shards, create the new index and reindex into it. A resize of a Lucene index works as in stock, but not into an Infino-backed index (`index.infino.enabled: true` in the target's settings).

## Writes

**Shard mode.** Writes take OpenSearch's own path: each primary shard indexes the document, writes it to the translog and replicates it as usual, and adds it to the shard's batch. The batch is committed to the table when the translog syncs, on a refresh or a flush, or when it reaches `infino.engine.batch.docs` or `infino.engine.batch.bytes`, after the shard's in-sync copies hold the operations it covers. Until a commit takes them, the translog keeps the writes, so a node that stops replays them.

**A hosted account at its limit.** The service takes no new rows from an account that holds as many rows, or vectors, as it may, until some are deleted. In both modes a write is then answered 429 for each item, with the service's reason, which log shippers send again; stock answers a write to a disk past its flood stage the same way. Deletes are still taken, and dropping an index frees its rows. In shard mode a shard learns of the limit from a commit, so the writes that commit carries are already acknowledged: they stay in the translog, searches don't find them yet, `docs.count` counts them, and later writes to the shard get the 429. The shard tries them again on its own, after a pause that grows to 30 seconds, so they land without another request once there is space, and the shard then takes new writes.

Index state management goes on at the limit, so a policy can delete the old indices that fill the account. It saves a lock and its progress before each step, to its indices `.opendistro-job-scheduler-lock` and `.opendistro-ism-config`; in proxy mode, the default for them, the node that writes the table keeps those writes in memory while the service refuses them, answers gets of them from there, and writes them to the table once the service takes rows again, trying every 10 seconds. It keeps at most 10,000 documents or 16 million characters per index, and refuses what is past that with 429. Nothing is stored on the node: if it stops while the account is full, or the index's primary moves, the progress since the limit was reached is lost and the policy goes on from the last step in the table. A rollover or delete already made is then found made; a step that sends a notification or takes a snapshot may run twice, or, when the account filled while it ran, be marked failed, to be retried by hand. What a person asks for is not kept: saving a policy, adding one to an index and changing an index's policy answer 429 until there is space, and so an index a rollover makes meanwhile gets its policy later, at the sweep that runs every 10 minutes. A retry of a failed step is kept in memory only. The history index misses the steps made at the limit, and a search of `.opendistro-ism-config` finds progress as it stood when the account filled.

**Proxy mode.** Each engine append is a commit, and a bulk is acknowledged only after the append carrying its writes, so an acknowledged write is durable.

- **Visibility.** Every acknowledged write is refreshed. `index.refresh_interval` does not delay it, and a get with `realtime=false` finds it as a search does; stock would wait for the next refresh. Over the node's own storage, a search answered on a node other than the one that writes the table may trail a write by up to a second; with `refresh=true`, `wait_for` or `_refresh`, the nodes that answer searches of the table read its latest commit before the write or refresh is acknowledged, so the next search there sees it. In proxy mode that is every node of the cluster, so such a write waits on the slowest node to answer (at most 10 s) and costs one read of the table's pointer on each node. In shard mode it is the nodes holding a copy of the shard; a SQL query sent to a node holding none may still trail by up to a second. A node that does not answer within 10 s, or takes more than 2 s, is not asked again for 30 s, and its searches may trail by up to a second meanwhile. On the hosted service a read may trail a write by `infino.platform.read_window`; with `refresh=true` or `wait_for`, the write is acknowledged only after that window, so the next search sees it. A get or multi-get goes to the node that writes the table. In shard mode that node keeps each shard's writes from the last window in memory (up to 64 MB of source a shard; past that a commit waits out the window) and answers a get from there; in proxy mode a get of a document that node wrote within the window waits for the rest of it, so it finds the write.
- **Grouped commits.** A bulk that arrives while no append is running starts one at once. Bulks that arrive during an append go into the next one.
- **Replace, delete, update.** Indexing an existing id replaces it, and a delete removes it. An update merges into the document (partial `doc`, `doc_as_upsert`, `upsert`); update scripts are refused. Updates apply in order, including two updates of one document in the same bulk.
- **No lookup for new ids.** Which ids exist is answered by the id column's term index, so a stream of new documents pays no lookup.
- **Several indices.** A bulk over several indices is applied index by index, and its items are answered in order.
- **A new writer cuts off the old one.** When another copy of the index becomes the one that writes its table, its node first commits a marker to the table. From then on the table refuses every commit of the node that wrote it before, even one that was paused or cut off from the cluster and does not know it lost the role, and that node answers its writes 503 for the client to send again. On a hosted account the service keeps no such marker yet, so this cut-off does not apply there.

In proxy mode, a batch's writes and deletes are two mutations, with the deletes after the append. If a node stops between them, the batch is not acknowledged; the client's retry applies both again, and both are idempotent. If a delete fails after its append committed, only the delete items fail (500).

**A value too long for one term.** In both modes, a document whose `keyword` value, or a value a `keyword` multi-field indexes, is longer than one Lucene term (32,766 bytes in UTF-8) is refused with stock's 400 and reason. One difference: when two fields of a document are too long, the reason names the first by field name, while stock names the first in the order the document gives them.

## Request ids in logs

Send `X-Request-Id` or `X-Opaque-Id` with a request, and every line Infino logs for it leads with the id, so one search of the node's logs finds them all:

```
[X-Request-Id=4bf92f3577b34da6a3ce929d0e0e4736] [infino] ...
[X-Request-Id=4bf92f3577b34da6a3ce929d0e0e4736] [capi] delete_osids: ...
```

This covers the plugin's own lines and the native bridge's (on stderr). With both headers, the line carries both, `X-Request-Id` first. OpenSearch passes `X-Opaque-Id` on every release; `X-Request-Id` only on releases that copy it into the request context (3.9 does). An id is cut to 128 characters, and a character outside printable ASCII, or a bracket or `=`, is written as `_`, so an id cannot begin a log line of its own.

In proxy mode, Infino answers a search, count, multi-search, get and bulk on the node that receives it, so nearly every line about such a request is Infino's and carries the id. In shard mode, the lines OpenSearch itself writes around the shards (coordination, transport, slow logs) are in OpenSearch's own format, which shows `X-Opaque-Id` only where stock does.

## Build and test

```bash
./scripts/build.sh          # the bridge and the plugin zip, for OPENSEARCH_VERSION (default 3.10.1)
cd plugin && gradle check   # precommit, unit tests, and the REST suites on a test cluster with the bridge
./scripts/check-all.sh      # the same check on every supported release
```

`gradle check` loads the bridge as `libinfino_capi.so`; on macOS pass `-Dinfino.lib=$PWD/../infino-capi/target/release/libinfino_capi.dylib`. `check-all.sh` reads the bridge from `INFINO_LIB` and the releases from `RELEASES` (default `3.10.1 3.9.0`).

OpenSearch's own YAML REST suites (index, get, bulk, update, delete, search, aggregations, scroll and the rest of the document and search APIs, from the release's `rest-api-spec` artifact) run in tasks of their own, outside `check`. CI does not run them, so run them before a change to how documents are written or searched:

```bash
cd plugin
gradle coreYamlRestTest         # every index in shard mode
gradle coreYamlRestTestProxy    # every index in proxy mode
gradle coreYamlRestTestLucene   # the same cluster without the plugin: the baseline
```

A test that fails on the baseline fails because of the test cluster (the security plugin, the single node), not because of Infino.

Tests known not to pass are skipped, so a run reports 0 failures and any failure is a regression. They are listed in `plugin/src/yamlRestTest/core-denylist.txt`, one per line, each tagged and with its reason: `[gap]` for a test that needs a feature Infino does not have yet, `[bug]` for any other failure (a wrong answer, a 500, or a refusal of what an existing feature should handle), `[by-design]` for a test that asserts stock behaviour Infino improves on purpose (the first three narrowed to one mode as `[gap:proxy]`, `[by-design:proxy]` or `[bug:shard]`), and `[cluster]` for a test that fails on the baseline too. `-Dinfino.core.skip` chooses how much is skipped:

```bash
gradle coreYamlRestTest -Dinfino.core.skip=all    # the default: every entry for the mode
gradle coreYamlRestTest -Dinfino.core.skip=gaps   # all but [bug]: the known bugs run and fail
gradle coreYamlRestTest -Dinfino.core.skip=none   # nothing: shows which entries pass now
```

`scripts/core-denylist.py shard|proxy|lucene` reads a run's results and prints the failures no entry covers, as lines to tag and add; the entries whose tests that ran all passed, which can go; and the `[bug]` entries a wider entry of another tag already skips, which `skip=gaps` cannot run. It exits 1 when a failure is not covered, including one outside any YAML test, such as a suite whose cluster failed during setup. It reads the XML the task left, so check the task itself ran.

No OpenSearch checkout is needed: the plugin builds against the release named by `OPENSEARCH_VERSION`, pulled from Maven. `gradle check` builds against one release; `check-all.sh` runs it on both supported releases, 3.9.0 and 3.10.1. Both need Gradle 9.4.1 or later, which `check-all.sh` reads from `GRADLE`.

## Repository layout

| Path | |
|---|---|
| `plugin/` | The OpenSearch plugin (`org.opensearch.infino`): the engine and query phase of shard mode, the bulk, search and get filters of proxy mode, the query translator, aggregations, the batching writer, kNN and hybrid queries, and the SQL route. |
| `infino-capi/` | The native bridge, a Rust `cdylib` over the `infino` crate: JSON in, JSON or columns out, with every document checked against the declared columns. |
| `scripts/` | `build.sh`, `run.sh` (install into a distribution and start a node), `check-all.sh`, and `smoke-image.sh` (run an image and check that the plugin serves it). |
| `docker/` | The image's Dockerfile and entrypoint, for Docker Compose and the published images. |
| `.github/workflows/` | `ci.yml`, the check every pull request passes, and `release.yml`, which publishes a release from a `vX.Y.Z` tag. |
| `bench/` | `bench.py` (`python3 bench.py 3000000`, with `INFINO_BENCH_ITERS=3` and, to print the node's RSS around each query, `INFINO_BENCH_PID=<pid>`): indexing and query latency against stock Lucene. `local-nodes.sh` starts a stock, a shard-mode and a proxy-mode node side by side, and `big5.py` loads big5 documents into them and times big5's searches against stock's answers (both Linux only). |

## License

Apache-2.0; see [LICENSE](LICENSE). The bridge and the plugin use only the published `infino` crate, which is Apache-2.0 too.

## Contributing and security

Bugs and feature requests go in [the issues](https://github.com/infino-ai/opensearch-infino/issues), and pull requests are welcome: [CONTRIBUTING.md](CONTRIBUTING.md) covers the build, the checks a pull request must pass, and the sign-off each commit needs. Everyone taking part follows the [code of conduct](CODE_OF_CONDUCT.md). Report a security problem privately, as [SECURITY.md](SECURITY.md) describes, not in a public issue.
