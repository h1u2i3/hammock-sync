# AMAN patch: quarantine documents rejected by `validate_doc_update`

This branch is a fork of [hammock-sync](https://github.com/hammock-sync/hammock-sync) pinned to
upstream tag `1.1.0`. It carries exactly one behavioural change, described below. Everything else
is upstream code, unmodified.

Branch: `aman/forbidden-quarantine` (base: `1.1.0`).

---

## 1. Why

`POST /{db}/_bulk_docs` with `new_edits:false` answers **HTTP 201** even when
`validate_doc_update` rejects some of the documents. The rejection appears only inside the response
body:

```json
[{"id":"bad-1","rev":"1-bbb222","error":"forbidden","reason":"probe: doc marked reject"}]
```

Accepted documents are stored and simply absent from that array. Verified against CouchDB 3.5.3:
a mixed batch returns an array containing only the rejected document, and re-pushing an
already-stored revision returns `[]` (idempotent).

Upstream `CouchClientWrapper.bulkCreateSerializedDocs` treats "non-empty response" as "unknown API
error" and throws. Because the throw happens before `PushStrategy` writes its checkpoint, the
whole push channel stalls and **retries the same batch forever** — one permanently rejected
document blocks every later document from ever reaching the server, with no way to recover except
editing that one document.

For the AMAN clinic app this is a live scenario: the server-side `validate_doc_update` enforces six
rules (ID card immutable after enrolment, signed records immutable, deletes limited to drafts by
their author, `doctorId` must match the authenticated user, seed dictionary entries not physically
deletable, account documents admin-only). Any of them can reject a local draft.

## 2. What this patch changes

| File | Change |
|---|---|
| `CouchDB.java` | New `default List<Response> bulkCreateSerializedDocsVerbose(...)`. Default implementation delegates to the legacy method, so existing implementations keep the strict behaviour. |
| `CouchClientWrapper.java` | Implements the verbose method: returns per-document responses instead of throwing. Legacy `bulkCreateSerializedDocs` untouched. |
| `PushStrategy.java` | Calls the verbose method. `forbidden` → log + post `ReplicationDocumentRejected` on the event bus, then continue. Any other error (`unauthorized`, `conflict`, `bad_request`, unknown) → still throws, so real protocol failures are not swallowed. Checkpoint advances normally. |
| `event/notifications/ReplicationDocumentRejected.java` | New public event (`documentId`, `revision`, `error`, `reason`). Public because the application has to subscribe to it; internal event classes are package-private and unusable from outside. |
| `PushStrategyMockTest.java` | The mock-based test that verified `bulkCreateSerializedDocs` now verifies the verbose method and stubs it with an empty list. |

Net: 3 production files, 1 new class, ~50 lines. Pull path (`PullStrategy`) and request construction
(`CouchClient`) are untouched, so downloads behave exactly like upstream `1.1.0`.

## 3. What the application must do

The event is the contract, and it is *not* optional: after the checkpoint advances, the rejected
revision will not be pushed again by itself.

```kotlin
replicator.eventBus.register(object {
    @Subscribe
    fun onRejected(e: ReplicationDocumentRejected) {
        // persist (docId, rev, error, reason); show "cloud sync rejected: <reason>" on the card
        deadLetterDao.upsert(e.documentId, e.revision, e.error, e.reason)
    }
})
```

Why a rejected revision never comes back on its own: the push feed is
`SELECT doc_id, max(sequence) FROM revs WHERE sequence > <checkpoint>`. Skipping the document while
advancing the checkpoint moves it behind the watermark, so it is not selected again.

The only automatic retry is a **new local revision** — when the doctor edits the draft, the new
revision gets a new sequence and re-enters the feed. Manual retry must go through the application's
own API (`POST /records`), which returns an explicit `403` with a readable reason. There is no
`retryRejectedDocuments()` in this fork, because the push layer cannot inject a document that sits
below the checkpoint without rewinding it (which would re-push everything).

Ordering guarantee: `EventBus` is a thin wrapper over Guava's `EventBus`, and `post` is
synchronous. A subscriber that persists the event before returning has therefore recorded the
rejection before `PushStrategy` writes the checkpoint.

## 4. Not done in this branch

- **No tests were run.** This machine has no JDK, so nothing was compiled. The existing
  `CouchClientWrapperMockTest` (which asserts the legacy method throws) is untouched and should
  still pass; `PushStrategyMockTest` was updated but not executed.
- **Unit tests for the new behaviour are missing.** Planned cases: mixed response (1 accepted +
  1 `forbidden`) → one event, checkpoint written; `unauthorized`/`conflict` → exception, no
  checkpoint; empty response → no event; subscriber persistence completed before `post` returns.
- **Integration test with a real CouchDB** is not added. A working probe that creates a temp
  database, installs a rejecting `validate_doc_update`, exercises five batch shapes and cleans up
  lives in the AMAN repository at `.workbuddy/verify-cache/probe-bulk-docs.mjs`.
- `unauthorized` is deliberately treated as fatal. The AMAN `validate_doc_update` only throws
  `forbidden`, so an `unauthorized` response would mean the rules changed, and stopping is the
  correct reaction. Note this is *not* how expired credentials surface: an invalid JWT fails the
  whole request with `401` before `validate_doc_update` runs.

## 5. Building and publishing

- Gradle wrapper is 8.14.3, JDK 17, Android Gradle Plugin 8.13.2, `compileSdk 36`.
- `VERSION` in this branch is `1.1.0-aman.1`. It must stay distinct from upstream's `1.1.0` so the
  artifact cannot be confused with the published one.
- Before publishing to a private repository, change `group` in the root `build.gradle` from
  `org.hammock-sync` to your own coordinates. Keeping upstream's group in a private repository
  creates an ambiguous coordinate: the same `org.hammock-sync:datastore-android` would exist both
  on Maven Central and in your repository, and resolution would depend on repository order.
- License: Apache-2.0. Redistribution of modified sources requires keeping the license and NOTICE
  files and stating that the files were changed.

## 6. Keeping in sync with upstream

```bash
git fetch upstream
git log --oneline aman/forbidden-quarantine..upstream/main   # what changed upstream
git checkout -b merge/upstream-<date> aman/forbidden-quarantine
git merge upstream/main
```

The patch touches one call site inside `processOneChangesBatch`. If upstream rewrites that loop,
re-apply the five-line classification block by hand rather than resolving mechanically. If upstream
fixes per-document rejection handling itself, drop this branch.
