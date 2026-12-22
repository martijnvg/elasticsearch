/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import org.apache.lucene.store.DataOutput;

import java.io.IOException;
import java.util.Arrays;

/**
 * Builds the table of {@link HashSkip}. It holds the hash and the entry of every distinct value of every chunk until the
 * column ends, as the size of the table and the width of an entry are known only then.
 *
 * <p>This holds 12 bytes for each value on the heap, plus 8 for each slot while the table is built. That is a prototype's
 * bound: a production writer would stage the pairs in a temporary file, cut by the high bits of the hash, and build the
 * table a part at a time.
 */
final class HashTableBuilder {

    private final int tagBits;
    private long[] hashes = new long[1024];
    private int[] entries = new int[1024];
    private int size;

    HashTableBuilder(int tagBits) {
        if (tagBits < 1 || tagBits > HashSkip.MAX_TAG_BITS) {
            throw new IllegalArgumentException("tag bits must be in [1, " + HashSkip.MAX_TAG_BITS + "], got " + tagBits);
        }
        this.tagBits = tagBits;
    }

    /** Takes a distinct value of {@code entry} by its hash. Entries arrive in order, and each value of an entry once. */
    void add(long hash, int entry) {
        if (size == hashes.length) {
            final int grown = Math.toIntExact(Math.min(Integer.MAX_VALUE - 8, (long) size * 2));
            if (grown <= size) {
                throw new IllegalStateException("a hash table holds at most [" + size + "] values");
            }
            hashes = Arrays.copyOf(hashes, grown);
            entries = Arrays.copyOf(entries, grown);
        }
        hashes[size] = hash;
        entries[size] = entry;
        size++;
    }

    /** The bytes the table and its trailer take for the values so far, over {@code entryCount} entries. */
    long bytes(int entryCount) {
        return HashSkip.tableBytes(size, tagBits, entryCount);
    }

    /**
     * Writes the table and its trailer for a column of {@code entryCount} entries, and returns the bytes written, which are
     * {@link #bytes} of the same count.
     */
    long writeTo(DataOutput out, int entryCount) throws IOException {
        final int entryBits = HashSkip.entryBits(entryCount);
        final int width = tagBits + entryBits;
        final long bucketCount = HashSkip.buckets(size);
        if (bucketCount * HashSkip.BUCKET_SLOTS > Integer.MAX_VALUE - 8) {
            throw new IllegalStateException("a hash table of [" + size + "] values needs too many buckets: " + bucketCount);
        }
        final int buckets = (int) bucketCount;
        final long[] slots = new long[buckets * HashSkip.BUCKET_SLOTS];
        for (int i = 0; i < size; i++) {
            final long hash = hashes[i];
            final long value = (HashSkip.tag(hash, tagBits) << entryBits) | (entries[i] + 1L);
            int bucket = HashSkip.bucket(hash, buckets);
            // The table has fewer values than slots, so a free slot is always found.
            place: while (true) {
                final int base = bucket * HashSkip.BUCKET_SLOTS;
                for (int s = 0; s < HashSkip.BUCKET_SLOTS; s++) {
                    if (slots[base + s] == 0) {
                        slots[base + s] = value;
                        break place;
                    }
                }
                bucket = bucket + 1 == buckets ? 0 : bucket + 1;
            }
        }
        long written = 0;
        long pending = 0;
        int pendingBits = 0;
        for (long slot : slots) {
            // Fewer than 8 bits wait, and a slot is at most 55 bits, so the shift never drops a bit.
            pending |= slot << pendingBits;
            pendingBits += width;
            while (pendingBits >= Byte.SIZE) {
                out.writeByte((byte) pending);
                pending >>>= Byte.SIZE;
                pendingBits -= Byte.SIZE;
                written++;
            }
        }
        if (pendingBits > 0) {
            out.writeByte((byte) pending);
            written++;
        }
        for (int i = 0; i < HashSkip.PADDING_BYTES; i++) {
            out.writeByte((byte) 0);
        }
        out.writeInt(tagBits);
        out.writeInt(entryBits);
        out.writeInt(buckets);
        written += HashSkip.PADDING_BYTES + HashSkip.TRAILER_BYTES;
        assert written == bytes(entryCount) : written + " != " + bytes(entryCount);
        return written;
    }
}
