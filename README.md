# template-search

The Valxel template for a product's search: a PostgreSQL full-text index kept from events, and one
query function that only returns what the caller may read (Java 21, Spring Kafka). It's an event
worker: services publish what changed and write nothing (VX-16); this keeps the index.

| Event | Data | What happens |
| --- | --- | --- |
| `valxel.search.document.upserted.v1` | `id`, `kind`, `tenant`, `title`, `body`, `readers` (1 to 200 principals), `url` (a path or https) | The document as it is now replaces what the index had |
| `valxel.search.document.deleted.v1` | `id` | Removed from the index, and remembered so a late, older upsert can't restore it |

Producers key both events by document id, so one document's changes arrive in order. The index keeps
each document's newest change (by offset); replaying the topic rebuilds it.

**Querying.** A product's service calls the database function with a read-only login:

```sql
select * from search_documents_for(q, caller_tenant, caller_principals, kinds, max_results)
-- id, kind, title, url, snippet (matched words in <b>), rank; best first, 20 by default, 100 at most
```

- `q` is a web-style query: words, `"a phrase"`, `-not`, `or`. English stemming, and title words
  rank above body words.
- **Access.** The service passes the caller's tenant and principals (their user id, groups and roles,
  in the product's own names), taken from their token, never from the request. A document is found
  only in its own tenant, by a caller who holds at least one of its `readers`. A document with no
  readers can't be indexed.
- The feature's flag and the product events for searches belong in that service. This worker counts
  `document_indexed` and `document_removed`.

**Limits.** Postgres full text suits a few million documents per plane. Past that, or for facets,
typo tolerance or many languages, move the index to OpenSearch; the events stay the same. The
language is set in the migration (`english`): change it in a new migration and replay the topic.

**Data.** The index holds what the documents say. In a PHI product it is PHI, kept like any other
store. Logs, spans and error reports carry document ids only, never text or queries.

Everything else (idempotent apply, dead letters, product events, tracing, error reports) works as in
the event-worker template.
