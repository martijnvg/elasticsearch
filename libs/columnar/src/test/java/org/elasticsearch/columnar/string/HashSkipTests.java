/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.columnar.ColumnarTestUtils;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.NavigableSet;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicLong;

import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;

/**
 * The hash table of chunks that a column with a segment filter writes in place of its filters. Every query is checked
 * against the values, as a table that keeps too few chunks loses matches and one that keeps too many only costs reads.
 */
public class HashSkipTests extends ColumnarStringTestCase {

    private static StringColumnOptions table(StringColumnOptions.Sizes sizes, int tagBits) {
        return filters(sizes).withMembershipHashTable(tagBits);
    }

    private static StringColumnOptions filters(StringColumnOptions.Sizes sizes) {
        return PlainStringColumnSkipperTests.plain(false, sizes).withMembershipFilter(16).withMembershipSegmentFilter(true);
    }

    private static BytesRef[] randomPool(int size, int length) {
        final BytesRef[] pool = new BytesRef[size];
        for (int i = 0; i < size; i++) {
            pool[i] = new BytesRef(randomAlphaOfLength(length) + i);
        }
        return pool;
    }

    private void assertTermQueries(BytesRef[][] docSlots, BytesRef[] pool, StringColumnReader reader, int queries) throws IOException {
        for (int q = 0; q < queries; q++) {
            final BytesRef term = randomBoolean() ? randomFrom(pool) : new BytesRef(randomAlphaOfLengthBetween(0, 24));
            StringMatchOracle.assertMatches(docSlots, term::equals, () -> reader.matchTerm(term));
        }
    }

    private void assertAnyOfQueries(BytesRef[][] docSlots, BytesRef[] pool, StringColumnReader reader, int queries, int maxTerms)
        throws IOException {
        for (int q = 0; q < queries; q++) {
            final NavigableSet<BytesRef> terms = new TreeSet<>();
            final int size = between(1, maxTerms);
            while (terms.size() < size) {
                terms.add(randomBoolean() ? randomFrom(pool) : new BytesRef(randomAlphaOfLength(14) + terms.size()));
            }
            final Set<BytesRef> membership = new HashSet<>(terms);
            StringMatchOracle.assertMatches(docSlots, terms::contains, () -> reader.matchAnyOf(terms, membership));
        }
    }

    public void testTermQueriesAgreeWithTheValuesWhateverTheShape() throws IOException {
        for (int round = 0; round < 10; round++) {
            final StringColumnOptions.Sizes sizes = PlainStringColumnSkipperTests.sizes(
                randomValidBlockSize(),
                randomFrom(256, 1024, 8192),
                randomFrom(32, 200, 4096)
            );
            final BytesRef[] pool = randomPool(between(2, 3000), between(0, 20));
            final BytesRef[][] docSlots = randomDocSlotsFrom(pool, between(300, 3000), randomBoolean(), randomBoolean());
            // Short tags let many values share a tag, which keeps more chunks but must never lose one.
            withColumn(docSlots, table(sizes, between(1, HashSkip.MAX_TAG_BITS)), (metadata, reader) -> {
                final StringColumnMetadata.Plain.Skipper skipper = ((StringColumnMetadata.Plain) metadata).skipper();
                if (skipper != null) {
                    assertThat(skipper.kind(), anyOf(equalTo(HashSkip.ID), equalTo(IntervalSkip.ID)));
                }
                assertTermQueries(docSlots, pool, reader, 20);
                assertAnyOfQueries(docSlots, pool, reader, 3, 40);
                StringMatchOracle.assertMatches(docSlots, value -> true, () -> reader.matchRange(null, true, null, true));
            });
        }
    }

    public void testTableStandsInForTheFiltersAcrossManyChunks() throws IOException {
        for (int round = 0; round < 5; round++) {
            final StringColumnOptions.Sizes sizes = PlainStringColumnSkipperTests.sizes(128, 256, 32);
            final BytesRef[] pool = randomPool(between(2000, 4000), between(8, 20));
            final BytesRef[][] docSlots = randomDocSlotsFrom(pool, between(3000, 4000), randomBoolean(), randomBoolean());
            withColumn(docSlots, table(sizes, between(4, 16)), (metadata, reader) -> {
                final StringColumnMetadata.Plain.Skipper skipper = ((StringColumnMetadata.Plain) metadata).skipper();
                assertNotNull(skipper);
                assertEquals(HashSkip.ID, skipper.kind());
                assertThat("the column spans several groups", skipper.entryCount(), greaterThan(3 * BloomSkip.GROUP_SIZE));
                assertTermQueries(docSlots, pool, reader, 30);
                assertAnyOfQueries(docSlots, pool, reader, 5, 40);
            });
        }
    }

    public void testAValueInManyChunksIsFoundInEach() throws IOException {
        final StringColumnOptions.Sizes sizes = PlainStringColumnSkipperTests.sizes(128, 256, 32);
        // Few values over many documents, so each value is in most chunks and a bucket overflows into the next ones.
        final BytesRef[] pool = randomPool(between(20, 60), between(4, 12));
        final BytesRef[][] docSlots = randomDocSlotsFrom(pool, between(3000, 4000), randomBoolean(), randomBoolean());
        withColumn(docSlots, table(sizes, between(4, 16)), (metadata, reader) -> {
            final StringColumnMetadata.Plain.Skipper skipper = ((StringColumnMetadata.Plain) metadata).skipper();
            assertNotNull(skipper);
            assertEquals(HashSkip.ID, skipper.kind());
            for (BytesRef term : pool) {
                StringMatchOracle.assertMatches(docSlots, term::equals, () -> reader.matchTerm(term));
            }
            assertTermQueries(docSlots, pool, reader, 20);
        });
    }

    public void testATermSetTooLargeForTheTableScansEveryChunk() throws IOException {
        final StringColumnOptions.Sizes sizes = PlainStringColumnSkipperTests.sizes(128, 256, 32);
        final BytesRef[] pool = randomPool(3000, 12);
        final BytesRef[][] docSlots = randomDocSlotsFrom(pool, 3000, false, false);
        withColumn(docSlots, table(sizes, 8), (metadata, reader) -> {
            assertEquals(HashSkip.ID, ((StringColumnMetadata.Plain) metadata).skipper().kind());
            assertAnyOfQueries(docSlots, pool, reader, 2, HashSkip.MAX_TERMS + 200);
        });
    }

    /** Values that fall in runs, as the ids a node generates do: each run counts down by a few, then the counter jumps. */
    private static BytesRef[][] runsOfValues(int docs) {
        final BytesRef[][] docSlots = new BytesRef[docs][];
        long counter = between(1_000_000, 2_000_000);
        int left = 0;
        for (int doc = 0; doc < docs; doc++) {
            if (left-- <= 0) {
                counter = between(1_000_000, 90_000_000);
                left = between(20, 200);
            }
            counter -= between(1, 4);
            docSlots[doc] = new BytesRef[] { new BytesRef(String.format(Locale.ROOT, "id-%010d", counter)) };
        }
        return docSlots;
    }

    public void testValuesInRunsStillTakeIntervals() throws IOException {
        final StringColumnOptions.Sizes sizes = PlainStringColumnSkipperTests.sizes(128, 4096, 1024);
        final BytesRef[][] docSlots = runsOfValues(between(5000, 8000));
        withColumn(docSlots, table(sizes, 8), (metadata, reader) -> {
            final StringColumnMetadata.Plain.Skipper skipper = ((StringColumnMetadata.Plain) metadata).skipper();
            assertNotNull(skipper);
            assertEquals(IntervalSkip.ID, skipper.kind());
            for (int q = 0; q < 40; q++) {
                final BytesRef term = randomFrom(randomFrom(docSlots));
                StringMatchOracle.assertMatches(docSlots, term::equals, () -> reader.matchTerm(term));
            }
        });
    }

    public void testShuffledRunsTakeTheTable() throws IOException {
        final StringColumnOptions.Sizes sizes = PlainStringColumnSkipperTests.sizes(128, 4096, 1024);
        final List<BytesRef[]> shuffled = new ArrayList<>(Arrays.asList(runsOfValues(6000)));
        Collections.shuffle(shuffled, random());
        final BytesRef[][] docSlots = shuffled.toArray(new BytesRef[0][]);
        withColumn(docSlots, table(sizes, 8), (metadata, reader) -> {
            final StringColumnMetadata.Plain.Skipper skipper = ((StringColumnMetadata.Plain) metadata).skipper();
            assertNotNull(skipper);
            assertEquals(HashSkip.ID, skipper.kind());
            for (int q = 0; q < 40; q++) {
                final BytesRef term = randomBoolean()
                    ? randomFrom(randomFrom(docSlots))
                    : new BytesRef(String.format(Locale.ROOT, "id-%010d", between(0, 90_000_000)));
                StringMatchOracle.assertMatches(docSlots, term::equals, () -> reader.matchTerm(term));
            }
        });
    }

    public void testTheTableTakesLessThanTheFilters() throws IOException {
        final StringColumnOptions.Sizes sizes = PlainStringColumnSkipperTests.sizes(128, 1024, 4096);
        final BytesRef[] pool = randomPool(4000, 12);
        final BytesRef[][] docSlots = randomDocSlotsFrom(pool, 4000, false, false);
        final AtomicLong filterBytes = new AtomicLong();
        withColumn(docSlots, filters(sizes), (metadata, reader) -> {
            assertEquals(BloomSkip.SEGMENT_ID, ((StringColumnMetadata.Plain) metadata).skipper().kind());
            filterBytes.set(MembershipFilterRegion.bytes(metadata));
        });
        withColumn(docSlots, table(sizes, 8), (metadata, reader) -> {
            final StringColumnMetadata.Plain.Skipper skipper = ((StringColumnMetadata.Plain) metadata).skipper();
            assertEquals(HashSkip.ID, skipper.kind());
            final long tableBytes = MembershipFilterRegion.bytes(metadata);
            assertThat(tableBytes, greaterThan(0L));
            assertThat(tableBytes, lessThan(filterBytes.get()));
        });
    }

    public void testTagBitsOutOfRangeAreRefused() {
        expectThrows(IllegalArgumentException.class, () -> StringColumnOptions.DEFAULT.withMembershipHashTable(-1));
        expectThrows(IllegalArgumentException.class, () -> StringColumnOptions.DEFAULT.withMembershipHashTable(HashSkip.MAX_TAG_BITS + 1));
        assertEquals(0, StringColumnOptions.DEFAULT.membershipHashTagBits());
    }

    private static BytesRef[][] randomDocSlotsFrom(BytesRef[] pool, int maxDoc, boolean sparse, boolean multiValuedWithNulls) {
        final BytesRef[][] docSlots = new BytesRef[maxDoc][];
        for (int doc = 0; doc < maxDoc; doc++) {
            if (sparse && randomInt(3) == 0) {
                continue;
            }
            final BytesRef[] slots = new BytesRef[multiValuedWithNulls ? between(0, 4) : 1];
            for (int slot = 0; slot < slots.length; slot++) {
                slots[slot] = multiValuedWithNulls && randomInt(9) == 0 ? null : randomFrom(pool);
            }
            docSlots[doc] = slots;
        }
        return docSlots;
    }

    private static int randomValidBlockSize() {
        return ColumnarTestUtils.randomValidBlockSize();
    }
}
