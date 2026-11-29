/*
 * Copyright © 2017 IBM Corp. All rights reserved.
 *
 * Copyright © 2013 Cloudant, Inc. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file
 * except in compliance with the License. You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the
 * License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND,
 * either express or implied. See the License for the specific language governing permissions
 * and limitations under the License.
 */

package org.hammock.sync.internal.replication;

import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.argThat;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.hammock.common.RequireRunningCouchDB;
import org.hammock.sync.event.notifications.ReplicationDocumentRejected;
import org.hammock.sync.internal.mazha.CouchClient;
import org.hammock.sync.internal.mazha.Response;
import org.hammock.sync.event.Subscribe;

import org.junit.Assert;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.mockito.ArgumentMatcher;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Category(RequireRunningCouchDB.class)
public class PushStrategyMockTest extends ReplicationTestBase {

    // NB these tests call super.getPushStrategy() and then just overwrite the targetDb with a mock
    // database. Possibly a more pure approach would be to mock the entire strategy, but we still
    // want the eventBus to operate and fire events.

    @Test
    public void push_dbNotExist_errorCallback() throws
            Exception {
        // Prepare
        StrategyListener mockListener = mock(StrategyListener.class);
        CouchDB mockRemoteDb = mock(CouchDB.class);
        PushStrategy pushStrategy = super.getPushStrategy();
        pushStrategy.targetDb = mockRemoteDb;
        pushStrategy.eventBus.register(mockListener);
        when(mockRemoteDb.exists()).thenReturn(false);

        // Exec
        pushStrategy.run();

        // Verify
        // Make sure the checkpoint never get updated
        verify(mockRemoteDb, never()).putCheckpoint(anyString(), anyString());
        verify(mockListener).error(any(ReplicationStrategyErrored.class));
        verify(mockListener, never()).complete(any(ReplicationStrategyCompleted.class));

        Assert.assertEquals(0, pushStrategy.getDocumentCounter());
        Assert.assertEquals(0, pushStrategy.getBatchCounter());
    }

    @Test
    public void push_unknownRemoteDBError_pushAbortedAndErrorShouldBeCalled() throws
            Exception {
        // Prepare
        StrategyListener mockListener = mock(StrategyListener.class);
        CouchDB mockRemoteDb = mock(CouchDB.class);
        PushStrategy pushStrategy = super.getPushStrategy();
        pushStrategy.targetDb = mockRemoteDb;
        pushStrategy.eventBus.register(mockListener);

        BarUtils.createBar(datastore, "Tom", 31);

        doThrow(new RuntimeException("Mocked error.")).when(mockRemoteDb).revsDiff(any(Map.class));
        when(mockRemoteDb.exists()).thenReturn(true);

        // Exec
        pushStrategy.run();

        // Verify
        // Make sure the checkpoint never get updated
        verify(mockRemoteDb, never()).putCheckpoint(anyString(), anyString());
        verify(mockListener).error(any(ReplicationStrategyErrored.class));
        verify(mockListener, never()).complete(any(ReplicationStrategyCompleted.class));

        Assert.assertEquals(0, pushStrategy.getDocumentCounter());
        Assert.assertEquals(1, pushStrategy.getBatchCounter());
    }

    @Test
    public void push_noMissingRevisions_noDataShouldBePushed() throws Exception {
        //Prepare
        StrategyListener mockListener = mock(StrategyListener.class);
        CouchDB mockRemoteDb = mock(CouchDB.class);
        PushStrategy pushStrategy = super.getPushStrategy();
        pushStrategy.targetDb = mockRemoteDb;
        pushStrategy.eventBus.register(mockListener);
        
        Bar bar = BarUtils.createBar(datastore, "Tom", 31);

        when(mockRemoteDb.getCheckpoint(anyString())).thenReturn("0", "1");
        when(mockRemoteDb.exists()).thenReturn(true);
        when(mockRemoteDb.revsDiff(any(Map.class))).thenReturn(new HashMap<String, CouchClient.MissingRevisions>());
        when(mockRemoteDb.bulkCreateSerializedDocsVerbose(any(List.class)))
                .thenReturn(Collections.emptyList());

        // Exec
        pushStrategy.run();

        // Verify
        verify(mockRemoteDb).bulkCreateSerializedDocsVerbose(argThat(new ArgumentMatcher<List>() {
            @Override
            public boolean matches(List argument) {
                Assert.assertTrue(argument instanceof List);
                Assert.assertEquals(0, ((List) argument).size());
                return true;
            }
        }));
        verify(mockListener, never()).error(any(ReplicationStrategyErrored.class));
        verify(mockListener).complete(any(ReplicationStrategyCompleted.class));

        Assert.assertEquals(0, pushStrategy.getDocumentCounter());
        Assert.assertEquals(2, pushStrategy.getBatchCounter());
    }


    @Test
    public void push_coordinatorThreadInterrupted_pushAbortedCorrectly() throws
            Exception {
        // Prepare
        StrategyListener mockListener = mock(StrategyListener.class);
        CouchDB mockRemoteDb = mock(CouchDB.class);

        PushStrategy pushStrategy = super.getPushStrategy();
        pushStrategy.eventBus.register(mockListener);
        when(mockRemoteDb.exists()).thenReturn(true);

        BarUtils.createBar(datastore, "Tom", 31);

        pushStrategy.setCancel();
        pushStrategy.run();

        // Verify
        // Make sure the checkpoint never get updated
        verify(mockRemoteDb, never()).putCheckpoint(anyString(), anyString());
        verify(mockListener).complete(any(ReplicationStrategyCompleted.class));
        verify(mockListener, never()).error(any(ReplicationStrategyErrored.class));

        Assert.assertEquals(0, pushStrategy.getDocumentCounter());
        Assert.assertEquals(0, pushStrategy.getBatchCounter());
    }
    
    /**
     * AMAN patch: a document rejected by the remote {@code validate_doc_update} must be reported
     * as an event <em>and</em> must not stop the batch. The checkpoint has to advance past it,
     * otherwise the next run retries the same revision forever (the upstream behaviour this
     * branch replaces).
     */
    @Test
    public void push_forbiddenDocument_isQuarantinedAndCheckpointAdvances() throws Exception {
        // Prepare
        StrategyListener mockListener = mock(StrategyListener.class);
        CouchDB mockRemoteDb = mock(CouchDB.class);
        PushStrategy pushStrategy = super.getPushStrategy();
        pushStrategy.targetDb = mockRemoteDb;
        pushStrategy.eventBus.register(mockListener);

        Bar bar = BarUtils.createBar(datastore, "Tom", 31);
        long lastSequence = datastore.getLastSequence();

        when(mockRemoteDb.exists()).thenReturn(true);
        // First round starts at 0; after the (partially) rejected batch the checkpoint is
        // written as lastSequence, so the second round sees no changes and the run finishes.
        when(mockRemoteDb.getCheckpoint(anyString())).thenReturn("0", String.valueOf(lastSequence));

        Map<String, CouchClient.MissingRevisions> missing =
                new HashMap<String, CouchClient.MissingRevisions>();
        CouchClient.MissingRevisions missingRevisions = new CouchClient.MissingRevisions();
        missingRevisions.missing = Collections.singleton(bar.getRevision());
        missing.put(bar.getId(), missingRevisions);
        when(mockRemoteDb.revsDiff(any(Map.class))).thenReturn(missing);

        Response rejected = mock(Response.class);
        when(rejected.getError()).thenReturn("forbidden");
        when(rejected.getReason()).thenReturn("this document type cannot be deleted");
        when(rejected.getId()).thenReturn(bar.getId());
        when(rejected.getRev()).thenReturn(bar.getRevision());
        when(mockRemoteDb.bulkCreateSerializedDocsVerbose(any(List.class)))
                .thenReturn(Collections.singletonList(rejected));

        // Exec
        pushStrategy.run();

        // Verify: one event with the id/rev of the rejected document, no error, run completed.
        verify(mockListener).rejected(argThat(new ArgumentMatcher<ReplicationDocumentRejected>() {
            @Override
            public boolean matches(ReplicationDocumentRejected event) {
                return bar.getId().equals(event.documentId)
                        && bar.getRevision().equals(event.revision)
                        && "forbidden".equals(event.error);
            }
        }));
        verify(mockListener, never()).error(any(ReplicationStrategyErrored.class));
        verify(mockListener).complete(any(ReplicationStrategyCompleted.class));

        // The checkpoint must move past the rejected revision, or it will be retried forever.
        verify(mockRemoteDb).putCheckpoint(anyString(), eq(String.valueOf(lastSequence)));

        // A rejected document is not a pushed document.
        Assert.assertEquals(0, pushStrategy.getDocumentCounter());
    }

    /**
     * AMAN patch: only {@code forbidden} is quarantined. Every other per-document error stays
     * fail-fast — it usually means auth/transport trouble, and silently skipping would hide it.
     */
    @Test
    public void push_nonForbiddenDocumentError_stillAbortsWithoutCheckpoint() throws Exception {
        // Prepare
        StrategyListener mockListener = mock(StrategyListener.class);
        CouchDB mockRemoteDb = mock(CouchDB.class);
        PushStrategy pushStrategy = super.getPushStrategy();
        pushStrategy.targetDb = mockRemoteDb;
        pushStrategy.eventBus.register(mockListener);

        Bar bar = BarUtils.createBar(datastore, "Tom", 31);

        when(mockRemoteDb.exists()).thenReturn(true);
        when(mockRemoteDb.getCheckpoint(anyString())).thenReturn("0");

        Map<String, CouchClient.MissingRevisions> missing =
                new HashMap<String, CouchClient.MissingRevisions>();
        CouchClient.MissingRevisions missingRevisions = new CouchClient.MissingRevisions();
        missingRevisions.missing = Collections.singleton(bar.getRevision());
        missing.put(bar.getId(), missingRevisions);
        when(mockRemoteDb.revsDiff(any(Map.class))).thenReturn(missing);

        Response unauthorized = mock(Response.class);
        when(unauthorized.getError()).thenReturn("unauthorized");
        when(unauthorized.getReason()).thenReturn("You are not authorized to access this db.");
        when(unauthorized.getId()).thenReturn(bar.getId());
        when(unauthorized.getRev()).thenReturn(bar.getRevision());
        when(mockRemoteDb.bulkCreateSerializedDocsVerbose(any(List.class)))
                .thenReturn(Collections.singletonList(unauthorized));

        // Exec
        pushStrategy.run();

        // Verify
        verify(mockRemoteDb, never()).putCheckpoint(anyString(), anyString());
        verify(mockListener).error(any(ReplicationStrategyErrored.class));
        verify(mockListener, never()).complete(any(ReplicationStrategyCompleted.class));
        verify(mockListener, never()).rejected(any(ReplicationDocumentRejected.class));
    }

    public class StrategyListener {

        @Subscribe
        public void complete(ReplicationStrategyCompleted rc) {
        }

        @Subscribe
        public void error(ReplicationStrategyErrored re) {
        }

        @Subscribe
        public void rejected(ReplicationDocumentRejected rdr) {
        }
    }


}
