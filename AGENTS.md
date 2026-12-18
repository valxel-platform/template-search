# Working on this repo

Built from the Valxel template for search (Java 21, Spring Kafka, Postgres full text): an index kept from events. README.md
explains the design; this file is what to know before changing it.

## Commands

```bash
./gradlew test        # unit and integration tests; needs Docker for Postgres and Kafka
./gradlew check
```

Run them before you call a change done.

## Where a change goes

| To change | Edit |
| --- | --- |
| What a document carries and how it's indexed | `search/DocumentUpsertedHandler.java`, `search/DocumentDeletedHandler.java` |
| Ranking, language, the query function services call | a new migration in `src/main/resources/db/migration/` (never edit an applied one) |
| What the image is checked against | `conformance.yaml` |

## Conventions

- Every query goes through `search_documents_for()`, with the caller's tenant and principals from their
  token. Never give services a way around it (a view, a grant on the table).
- A document with no readers is a broken contract: nobody could find it, so it's an error, not a quiet loss.
- A broken contract is an `InvalidEventException` (dead letters); the index is never half-updated.
- Document text and queries never go in logs, spans, events or error reports: ids only.
- Count what's indexed with `ProductEvents` (categories only).

## Don't edit

- `src/test/java/com/valxel/worker/probe/` and `src/test/resources/db/migration/V900__probes.sql`: the
  test-only handler the platform's own tests drive.
- Platform packages (`events`, `flags`, `outcomes`, `observability`): change them in the template, not per
  product.
- `.github/workflows/security.yml` and `.github/scripts/`: managed by the platform.
