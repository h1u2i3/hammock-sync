/*
 * Copyright © 2026 AMAN project. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.hammock.sync.event.notifications;

/**
 * Posted on the replicator's event bus when the remote database permanently rejected a single
 * document during a push.
 *
 * <p>CouchDB answers {@code POST /_bulk_docs} with HTTP 201 even when {@code validate_doc_update}
 * forbids some of the documents; the rejection only appears inside the response body
 * ({@code {"error":"forbidden","reason":"..."}}). {@code PushStrategy} turns that into this event
 * and keeps pushing the remaining documents, so one rejected document no longer blocks the whole
 * replication channel.</p>
 *
 * <p><strong>The rejected revision will not be pushed again by itself.</strong> The push feed is
 * driven by local sequences newer than the checkpoint, and the checkpoint advances past this
 * document. It is pushed again only when a new local revision is written (a new document edit),
 * or when the application uploads it through its own API. Receivers are therefore expected to
 * persist the event and surface it to the user.</p>
 *
 * <p>Events are posted synchronously: by the time {@code post} returns, the checkpoint for the
 * batch has not been written yet, so a subscriber that persists the event before returning is
 * guaranteed to durably record the rejection before progress is committed.</p>
 */
public class ReplicationDocumentRejected implements Notification {

    public ReplicationDocumentRejected(String documentId, String revision, String error,
                                       String reason) {
        this.documentId = documentId;
        this.revision = revision;
        this.error = error;
        this.reason = reason;
    }

    /** Identifier of the document that was rejected. */
    public final String documentId;

    /** Revision that was rejected, e.g. {@code 3-abc123}. */
    public final String revision;

    /** CouchDB error code reported for the document, currently always {@code forbidden}. */
    public final String error;

    /** Human readable reason produced by {@code validate_doc_update}. */
    public final String reason;

    @Override
    public String toString() {
        return String.format("ReplicationDocumentRejected[id=%s, rev=%s, error=%s, reason=%s]",
                documentId, revision, error, reason);
    }

    @Override
    public boolean equals(Object other) {
        if (other instanceof ReplicationDocumentRejected) {
            ReplicationDocumentRejected rej = (ReplicationDocumentRejected) other;
            return equal(documentId, rej.documentId)
                    && equal(revision, rej.revision)
                    && equal(error, rej.error)
                    && equal(reason, rej.reason);
        }
        return false;
    }

    @Override
    public int hashCode() {
        int result = documentId == null ? 0 : documentId.hashCode();
        result = 31 * result + (revision == null ? 0 : revision.hashCode());
        result = 31 * result + (error == null ? 0 : error.hashCode());
        result = 31 * result + (reason == null ? 0 : reason.hashCode());
        return result;
    }

    private static boolean equal(String a, String b) {
        return a == null ? b == null : a.equals(b);
    }
}
