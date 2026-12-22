/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.columnar;

import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.LeafReaderContext;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.get.GetResponse;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.columnar.string.ColumnarStringBinaryDocValues;
import org.elasticsearch.columnar.string.PlainStringColumnReader;
import org.elasticsearch.columnar.string.StringColumnReader;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.engine.VersionConflictEngineException;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.test.ESSingleNodeTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.startsWith;

/**
 * PROTOTYPE: the {@code _id} of a strict columnar index with random ids, which the writer serves with its Bloom filters, or with a
 * hash table of chunks when the system property {@code es.columnar_id_hash_tag_bits} is set. Run it both ways:
 * <pre>
 * ./gradlew :server:test --tests "org.elasticsearch.index.codec.columnar.ColumnarIdHashTableTests"
 * ./gradlew :server:test --tests "org.elasticsearch.index.codec.columnar.ColumnarIdHashTableTests" \
 *     -Dtests.jvm.argline="-Des.columnar_id_hash_tag_bits=12"
 * </pre>
 * The ids are random, so no interval serves them, and there are enough of them to fill many chunks.
 */
public class ColumnarIdHashTableTests extends ESSingleNodeTestCase {

    private static final String INDEX = "columnar-id-hash-index";
    private static final String MAPPING = """
        {"properties":{"@timestamp":{"type":"date"},"v":{"type":"keyword"}}}""";
    /** The kind of skip region the writer is expected to choose: the hash table where the property asks for it, else the filters. */
    private static final String EXPECTED_KIND = System.getProperty("es.columnar_id_hash_tag_bits") == null ? "4:" : "6:";

    @Override
    protected boolean forbidPrivateIndexSettings() {
        return false;
    }

    private IndexShard createIndex() {
        indicesAdmin().prepareCreate(INDEX)
            .setSettings(
                Settings.builder()
                    .put(IndexSettings.MODE.getKey(), randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR))
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .build()
            )
            .setMapping(MAPPING)
            .get();
        final IndexShard shard = getInstanceFromNode(IndicesService.class).indexServiceSafe(resolveIndex(INDEX)).getShard(0);
        assertTrue("the index has no inverted index for _id", shard.indexSettings().useColumnarIdBloomFilter());
        return shard;
    }

    public void testRandomIdsThroughUpdatesDeletesAndMerges() throws IOException {
        final IndexShard shard = createIndex();
        final Map<String, String> expected = new HashMap<>();
        final List<String> ids = new ArrayList<>();
        // A random id takes 16 bytes, so about 512 fill a chunk of 8KB, and 20k ids are some 40 chunks: more than one group of filters.
        for (int batch = 0; batch < 20; batch++) {
            final BulkRequestBuilder bulk = client().prepareBulk();
            for (int i = 0; i < 1000; i++) {
                final String id = UUIDs.randomBase64UUID(random());
                ids.add(id);
                expected.put(id, "first");
                bulk.add(prepareIndex(INDEX).setId(id).setSource("@timestamp", "2024-01-01T00:00:00Z", "v", "first"));
            }
            assertNoFailures(bulk.get());
        }
        indicesAdmin().prepareRefresh(INDEX).get();
        indicesAdmin().prepareForceMerge(INDEX).setMaxNumSegments(1).get();
        assertSkipRegion(shard);
        assertIds(expected, ids);

        // Updates and deletes leave old versions behind as soft-deleted documents with the same _id.
        final BulkRequestBuilder changes = client().prepareBulk();
        for (int i = 0; i < 2000; i++) {
            final String id = randomFrom(ids);
            if (randomInt(3) == 0) {
                changes.add(client().prepareDelete(INDEX, id));
                expected.remove(id);
            } else {
                // An index of a deleted id brings it back.
                changes.add(prepareIndex(INDEX).setId(id).setSource("@timestamp", "2024-01-01T00:00:00Z", "v", "second"));
                expected.put(id, "second");
            }
        }
        assertNoFailures(changes.get());
        indicesAdmin().prepareRefresh(INDEX).get();
        assertIds(expected, ids);

        indicesAdmin().prepareForceMerge(INDEX).setMaxNumSegments(1).get();
        assertSkipRegion(shard);
        assertIds(expected, ids);
    }

    private static void assertNoFailures(BulkResponse response) {
        assertFalse(response.buildFailureMessage(), response.hasFailures());
    }

    /** Every segment large enough for a skip region has the kind the writer was asked for. */
    private static void assertSkipRegion(IndexShard shard) throws IOException {
        int checked = 0;
        try (Engine.Searcher searcher = shard.acquireExternalSearcher("test", SplitShardCountSummary.IRRELEVANT)) {
            for (LeafReaderContext leaf : searcher.getLeafContexts()) {
                final BinaryDocValues values = leaf.reader().getBinaryDocValues("_id");
                assertNotNull(values);
                final StringColumnReader reader = ((ColumnarStringBinaryDocValues) values).reader();
                if (reader instanceof PlainStringColumnReader plain && leaf.reader().maxDoc() > 10_000) {
                    assertThat(plain.skipRegionDescription(), startsWith(EXPECTED_KIND));
                    checked++;
                }
            }
        }
        assertThat("no segment was large enough to check", checked, equalTo(1));
    }

    /** Gets find exactly the live ids with their latest values, and a create of a live id conflicts. */
    private void assertIds(Map<String, String> expected, List<String> ids) {
        for (int i = 0; i < 300; i++) {
            final String id = randomBoolean() ? randomFrom(ids) : UUIDs.randomBase64UUID(random());
            final GetResponse get = client().prepareGet(INDEX, id).get();
            final String value = expected.get(id);
            assertThat(id, get.isExists(), equalTo(value != null));
            if (value != null) {
                assertThat(id, get.getSource().get("v"), equalTo(value));
            }
        }
        final String live = randomFrom(expected.keySet());
        expectThrows(
            VersionConflictEngineException.class,
            () -> prepareIndex(INDEX).setId(live)
                .setOpType(DocWriteRequest.OpType.CREATE)
                .setSource("@timestamp", "2024-01-01T00:00:00Z", "v", "third")
                .get()
        );
    }
}
