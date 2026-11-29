# AMAN patch: quarantine documents rejected by `validate_doc_update`

This branch is a fork of [hammock-sync](https://github.com/hammock-sync/hammock-sync) pinned to
upstream tag `1.1.0`. It carries two behavioural changes, both about the same scenario:

1. a document rejected by `validate_doc_update` no longer stalls the push channel (§1–2);
2. that rejection is now observable from application code (§3, "where to subscribe").

Everything else is upstream code, unmodified.

Branch: `aman/forbidden-quarantine` (base: `1.1.0`), version `1.1.0-aman.2`.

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
| `ReplicatorImpl.java` | Relays `ReplicationDocumentRejected` from the strategy's event bus onto the replicator's own public bus (`Replicator#getEventBus()`). Without this relay the event is unreachable from application code — see §3. |
| `PushStrategyMockTest.java` | Stubs the verbose method in the existing tests, and adds two tests for this branch's behaviour: quarantine-and-continue for `forbidden`, still-abort for `unauthorized` (§8). |

Net: 4 production files, 1 new class, ~70 lines. Pull path (`PullStrategy`) and request
construction (`CouchClient`) are untouched, so downloads behave exactly like upstream `1.1.0`.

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

Ordering guarantee: `post` is synchronous, and `EventBus` is an in-tree reflective bus (not Guava,
despite the `@Subscribe`-shaped API). A subscriber that persists the event before returning has
therefore recorded the rejection before `PushStrategy` writes the checkpoint.

**Two traps in that bus, both verified in source:**

1. **Where to subscribe.** `PushStrategy` owns its own `EventBus` instance and posts the rejection
   there. That instance is `org.hammock.sync.internal.replication` internals and is not reachable
   through the `Replicator` interface. The only public surface is `replicator.getEventBus()`, which
   is `ReplicatorImpl`'s own bus — a *different* instance. Hence the relay in `ReplicatorImpl`
   (`@Subscribe public void documentRejected(...)` → `this.eventBus.post(dr)`). Subscribing to
   `DocumentStore.getEventBus()` **does not work** either: it is a third, unrelated instance.
2. **Subscriber exceptions are swallowed.** `EventBus.post` catches `InvocationTargetException`,
   logs it and continues. If the subscriber's own write fails (disk full, DB closed), the push still
   advances the checkpoint and the rejection is lost. The subscriber must therefore be infallible:
   catch its own errors, and keep a fallback that cannot fail (log to a file, at minimum).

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

- Gradle wrapper is 8.14.3, JDK 17, Android Gradle Plugin 8.13.2, `compileSdk 36`. See §7 for the
  build-script changes this branch carries so that a JDK 17-only Android project can compile it.
- `VERSION` in this branch is `1.1.0-aman.2`. It must stay distinct from upstream's `1.1.0` so the
  artifact cannot be confused with the published one. Bump the suffix whenever the behavioural
  contract changes, even without a tag: `-aman.1` = quarantine, `-aman.2` = quarantine + event relay
  (an app built against `-aman.1` cannot observe rejections at all).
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

## 7. Build adaptation (why this fork is consumable by a JDK 17 project)

Upstream's build scripts are written for a standalone multi-project build and carry a
Java-8-era toolchain configuration that does not do what it looks like it does. The AMAN Android
app has JDK 17 only and pulls this repository in as an included build, so four build-script
changes, no source change:

| # | File | Change | Why |
|---|---|---|---|
| 1 | `datastore-core/build.gradle` | `toolchain { languageVersion = JavaLanguageVersion.of(17) }`; `sourceCompatibility 1.8` kept | Upstream's `toolchain { sourceCompatibility = ... }` is a no-op: `JavaToolchainSpec` has no such property, so Groovy resolves the assignment against the outer `java` extension instead. The intent ("compile with a specific JDK") is now stated explicitly, and bytecode stays Java 8 because source/target compatibility are still 1.8. |
| 2 | `datastore-javase/build.gradle` | same | `datastore-core`'s tests depend on this project, so `:datastore-core:test` (where `PushStrategyMockTest` lives) configures and builds it too. |
| 3 | `settings.gradle` | `include 'sample'` commented out | The sample app adds the `androidx.navigation.safeargs` plugin and a full app configuration to every consumer's build. Re-enable it when working on the demo app itself. |
| 4 | `build.gradle` | Gradle version guard (`>= 8.13`, warn on `>= 9`) + comment pinning AGP `8.13.2` | In a composite build there is a single plugin classpath, so this fork and the app must use the same AGP. Without the guard, a too-old Gradle surfaces as an opaque plugin-resolution error. |

Consequences for the consumer:

- The app must declare `com.android.library` version `8.13.2` as well, and its wrapper must be 8.13
  or newer (this branch is written against 8.14.3).
- `languageVersion = 17` means a JDK 17 must be *discoverable* by Gradle (the running JVM counts).
  If the app later runs Gradle on JDK 21 only, either add
  `org.gradle.java.installations.paths` pointing at a JDK 17, or bump the number here.
- Do **not** run `publishToMavenLocal` to consume this: `VERSION` has no `SNAPSHOT`, so
  `signing.required` is true for that task and the build fails without GPG keys. Use `includeBuild`
  + `dependencySubstitution` instead (see the AMAN migration plan §3.0.3).
- `-source 8 -target 8` on javac 17 prints an "obsolete source value" / "bootstrap classpath not
  set" warning. It is a warning, not an error; switching to `options.release = 8` would silence it
  but changes how the class files are produced, so it was left as upstream configured it.
- **Set `ANDROID_HOME` in the environment.** As an included build this repository does *not* read
  the consuming app's `local.properties`, so without `ANDROID_HOME` the app build fails with
  "SDK location not found … vendor/hammock-sync/local.properties". The app's own
  `local.properties` + `ANDROID_HOME` together is the combination that works for both builds.

## 8. Verification status

Verified on 2026-11-29 (Windows 11, Temurin JDK 17.0.21, Gradle 8.14.3, AGP 8.13.2,
Android SDK Platform 36 / Build-Tools 35 + 37, CouchDB 3.5.3):

| Check | Command | Result |
|---|---|---|
| Kotlin consumer compiles against this fork | `:core:sync:compileDebugKotlin` in the app | pass |
| App debug APK links the fork | `:app:assembleDebug` | pass (58 MB APK) |
| Upstream push tests | `:datastore-core:integrationTest --tests '*PushStrategyMockTest*'` | 4/4 pass |
| **New quarantine tests** | same | 2/2 pass |

The two added tests in `PushStrategyMockTest` are the first ones that exercise this branch's actual
behaviour:

- `push_forbiddenDocument_isQuarantinedAndCheckpointAdvances` — a `forbidden` response produces
  `ReplicationDocumentRejected` with the rejected id/rev, the run completes without an error event,
  and `putCheckpoint` is written with the batch's last sequence (i.e. the rejected revision is not
  retried forever).
- `push_nonForbiddenDocumentError_stillAbortsWithoutCheckpoint` — `unauthorized` still aborts, no
  checkpoint is written and no rejection event is posted.

Note on running them: the class carries `@Category(RequireRunningCouchDB.class)`, so the default
`test` task excludes it ("No tests found for given includes"). Use `integrationTest` with a live
CouchDB, passing the endpoint through the environment because the test JVM only sees system
properties that the Gradle JVM itself inherited:

```bash
export JAVA_TOOL_OPTIONS="-Dtest.couch.uri=http://admin:<password>@127.0.0.1:5984"
./gradlew -p vendor/hammock-sync :datastore-core:integrationTest --tests '*PushStrategyMockTest*'
```

`-Dtest.couch.uri=...` on the `gradlew` command line alone is *not* enough: it lands on the client
JVM, and `datastore-core/build.gradle` forwards only the Gradle JVM's `test.*` properties to the
test worker.

