/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;

import java.io.IOException;

/**
 * A region of one hash table for the whole column, which maps the hash of each distinct value of a chunk to that chunk.
 * It keeps no value, only a short tag of its hash. A term query reads the bucket of its hash and keeps the chunks whose
 * tags match, so its cost does not grow with the column, where the filters of {@link BloomSkip} probe a filter for each
 * group of chunks. Its false positives are counted once for the whole column, not once for each chunk, so it needs no
 * filter of all the values in front of it. It serves values in no order and no runs, such as random ids, where the
 * intervals of {@link IntervalSkip} rule out too little, and the writer of {@link BloomSkip} writes it in place of its
 * filters when the column asks for it.
 *
 * <p>The region is a directory, then the table, then a trailer. The directory has an entry for each chunk: its first slot
 * and its first document. The table is {@code buckets} buckets of {@link #BUCKET_SLOTS} slots. A slot is
 * {@code tagBits + entryBits} bits, packed little-endian with no gaps: the tag in the high bits and the entry plus one in
 * the low bits, so a slot of zero is empty. A value goes to the first free slot of its bucket or, where that bucket is
 * full, of the buckets after it, wrapping at the end. A lookup reads buckets from the bucket of its hash and stops after
 * the first one that has an empty slot. {@link #PADDING_BYTES} bytes after the slots let a read take a whole long at the
 * last slot. The trailer is the tag bits, the entry bits and the count of buckets, as ints.
 *
 * <p>The bucket is picked by the high 32 bits of {@link org.elasticsearch.columnar.membership.Hash64#ofBytes}, as the
 * filters pick theirs, and the tag is its low bits.
 */
final class HashSkip implements PlainSkipKind {

    static final byte ID = 6;

    /** The most tag bits, which with the most entry bits keeps a slot read from one long at any bit offset. */
    static final int MAX_TAG_BITS = 24;

    /** The slots of a bucket. */
    static final int BUCKET_SLOTS = 4;

    /** The share of slots the table fills. */
    static final double LOAD = 0.85;

    /** The first slot and the first document of an entry. */
    static final int ENTRY_BYTES = Long.BYTES + Integer.BYTES;

    static final int DOC_FIELD = Long.BYTES;

    /** Zero bytes after the slots, so that a read of a long at the last slot stays in the region. */
    static final int PADDING_BYTES = Long.BYTES;

    /** The tag bits, the entry bits and the count of buckets. */
    static final int TRAILER_BYTES = 3 * Integer.BYTES;

    /** The most terms of a set query that are looked up, as for the filters. */
    static final int MAX_TERMS = BloomSkip.ANY_OF_MAX_TERMS;

    static final HashSkip INSTANCE = new HashSkip();

    private HashSkip() {}

    /** Whether {@code kind} is the region of a hash table. */
    static boolean isHash(byte kind) {
        return kind == ID;
    }

    /** The bits that hold an entry plus one, for a column of {@code entryCount} entries; zero is left for an empty slot. */
    static int entryBits(int entryCount) {
        return Math.max(1, Integer.SIZE - Integer.numberOfLeadingZeros(entryCount));
    }

    /** The buckets of a table of {@code values} values. */
    static long buckets(long values) {
        return Math.max(1, (long) Math.ceil(values / (BUCKET_SLOTS * LOAD)));
    }

    /** The bytes of the packed slots of a table of {@code buckets} buckets with slots of {@code width} bits. */
    static long slotBytes(long buckets, int width) {
        return (buckets * BUCKET_SLOTS * width + Byte.SIZE - 1) / Byte.SIZE;
    }

    /** The bytes of the table and its trailer, after the directory, for {@code values} values over {@code entryCount} entries. */
    static long tableBytes(long values, int tagBits, int entryCount) {
        return slotBytes(buckets(values), tagBits + entryBits(entryCount)) + PADDING_BYTES + TRAILER_BYTES;
    }

    /** The bucket of {@code hash} in a table of {@code buckets} buckets. */
    static int bucket(long hash, int buckets) {
        return (int) (((hash >>> 32) * buckets) >>> 32);
    }

    /** The tag of {@code hash}. */
    static long tag(long hash, int tagBits) {
        return hash & ((1L << tagBits) - 1);
    }

    @Override
    public byte id() {
        return ID;
    }

    @Override
    public Writer newWriter(Directory directory, IOContext context, String dataName, long numValues) {
        throw new IllegalStateException("a hash table region is written by the writer of filters, which chooses it");
    }

    @Override
    public Reader newReader(StringColumnMetadata.Plain.Skipper skipper, long numValues, IndexInput skipIndex) throws IOException {
        return new HashSkipReader(skipper, numValues, skipIndex);
    }
}
