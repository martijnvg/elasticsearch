/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.RandomAccessInput;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.columnar.membership.Hash64;

import java.io.IOException;
import java.util.Arrays;

/**
 * Reads the region of {@link HashSkip}. The first question about a term query looks up each of its terms in the table, and
 * keeps the entries whose tags match, in order. Every later question about the same query is answered from those entries,
 * so a walk over the candidates costs one lookup for each term, however many entries the column has.
 */
final class HashSkipReader implements PlainSkipKind.Reader {

    private final RandomAccessInput region;
    private final int entryCount;
    private final long numValues;
    private final long tableBase;
    private final int tagBits;
    private final int entryBits;
    private final int width;
    private final int buckets;
    private final long entryMask;
    private final long slotMask;
    private PlainSkipQuery probedQuery;
    /** The entries the probed query may touch, ascending, or null where the table cannot rule any out. */
    private int[] candidates;

    HashSkipReader(StringColumnMetadata.Plain.Skipper skipper, long numValues, IndexInput skipIndex) throws IOException {
        this.entryCount = skipper.entryCount();
        this.numValues = numValues;
        this.tableBase = (long) entryCount * HashSkip.ENTRY_BYTES;
        final long payload = skipper.payloadLength();
        final long length = tableBase + payload;
        final long room = skipIndex.length() - skipper.dataOffset();
        if (skipper.dataOffset() < 0 || length > room || payload < HashSkip.PADDING_BYTES + HashSkip.TRAILER_BYTES) {
            throw corruptRegion(skipper, skipIndex);
        }
        this.region = skipIndex.randomAccessSlice(skipper.dataOffset(), length);
        this.tagBits = region.readInt(length - HashSkip.TRAILER_BYTES);
        this.entryBits = region.readInt(length - 2 * Integer.BYTES);
        this.buckets = region.readInt(length - Integer.BYTES);
        if (tagBits < 1
            || tagBits > HashSkip.MAX_TAG_BITS
            || entryBits != HashSkip.entryBits(entryCount)
            || buckets < 1
            || payload != HashSkip.slotBytes(buckets, tagBits + entryBits) + HashSkip.PADDING_BYTES + HashSkip.TRAILER_BYTES) {
            throw corruptRegion(skipper, skipIndex);
        }
        this.width = tagBits + entryBits;
        this.entryMask = (1L << entryBits) - 1;
        this.slotMask = (1L << width) - 1;
    }

    private static CorruptIndexException corruptRegion(StringColumnMetadata.Plain.Skipper skipper, IndexInput skipIndex) {
        return new CorruptIndexException(
            "plain skip hash table at [" + skipper.dataOffset() + "] with [" + skipper.entryCount() + "] entries is invalid",
            skipIndex
        );
    }

    @Override
    public int entryCount() {
        return entryCount;
    }

    @Override
    public int firstDoc(int entry) throws IOException {
        checkEntry(entry);
        final int doc = region.readInt((long) entry * HashSkip.ENTRY_BYTES + HashSkip.DOC_FIELD);
        if (doc < 0) {
            throw corrupt(entry, "the entry starts at the document [" + doc + "]");
        }
        return doc;
    }

    @Override
    public long firstSlot(int entry) throws IOException {
        checkEntry(entry);
        final long slot = region.readLong((long) entry * HashSkip.ENTRY_BYTES);
        if (slot < 0 || slot >= numValues || (entry == 0 && slot != 0)) {
            throw corrupt(entry, "the first slot is [" + slot + "] of [" + numValues + "]");
        }
        return slot;
    }

    @Override
    public long endSlot(int entry) throws IOException {
        final long first = firstSlot(entry);
        final long end = entry + 1 < entryCount ? firstSlot(entry + 1) : numValues;
        if (end <= first) {
            throw corrupt(entry, "the entry ends at the slot [" + end + "] after starting at [" + first + "]");
        }
        return end;
    }

    @Override
    public int entryOf(long slot) throws IOException {
        int low = 0;
        int high = entryCount - 1;
        while (low < high) {
            final int middle = (low + high + 1) >>> 1;
            if (firstSlot(middle) <= slot) {
                low = middle;
            } else {
                high = middle - 1;
            }
        }
        if (slot < firstSlot(low) || slot >= endSlot(low)) {
            throw corrupt(low, "the slot [" + slot + "] is outside the entry");
        }
        return low;
    }

    @Override
    public boolean excludes(int entry, PlainSkipQuery query) throws IOException {
        checkEntry(entry);
        final int[] kept = candidatesOf(query);
        return kept != null && Arrays.binarySearch(kept, entry) < 0;
    }

    @Override
    public boolean includes(int entry, PlainSkipQuery query) {
        return false;
    }

    @Override
    public boolean mayExclude(PlainSkipQuery query) {
        final var terms = query == null ? null : query.terms();
        return terms != null && terms.isEmpty() == false && terms.size() <= HashSkip.MAX_TERMS;
    }

    @Override
    public int nextCandidate(int fromEntry, PlainSkipQuery query) throws IOException {
        final int from = Math.max(fromEntry, 0);
        final int[] kept = candidatesOf(query);
        if (kept == null) {
            return Math.min(from, entryCount);
        }
        int at = Arrays.binarySearch(kept, from);
        if (at < 0) {
            at = -at - 1;
        }
        return at < kept.length ? kept[at] : entryCount;
    }

    @Override
    public int candidatesEnd(int fromEntry, PlainSkipQuery query) throws IOException {
        final int[] kept = candidatesOf(query);
        if (kept == null || kept.length == 0) {
            return entryCount;
        }
        // The candidates are known, so the last one bounds every entry the query can touch.
        return Math.max(kept[kept.length - 1] + 1, fromEntry + 1);
    }

    /** The entries {@code query} may touch, ascending, or null where the table cannot rule any out. */
    private int[] candidatesOf(PlainSkipQuery query) throws IOException {
        if (query != probedQuery) {
            candidates = mayExclude(query) ? lookUp(query.terms()) : null;
            probedQuery = query;
        }
        return candidates;
    }

    private int[] lookUp(Iterable<BytesRef> terms) throws IOException {
        int[] found = new int[8];
        int count = 0;
        for (BytesRef term : terms) {
            final long hash = Hash64.ofBytes(term);
            final long tag = HashSkip.tag(hash, tagBits);
            int bucket = HashSkip.bucket(hash, buckets);
            for (int read = 0; read < buckets; read++) {
                boolean hasEmpty = false;
                final long base = (long) bucket * HashSkip.BUCKET_SLOTS;
                for (int s = 0; s < HashSkip.BUCKET_SLOTS; s++) {
                    final long slot = slot(base + s);
                    if (slot == 0) {
                        hasEmpty = true;
                    } else if ((slot >>> entryBits) == tag) {
                        final long entry = (slot & entryMask) - 1;
                        if (entry >= entryCount) {
                            throw corrupt(bucket, "a slot of the bucket names the entry [" + entry + "] of [" + entryCount + "]");
                        }
                        if (count == found.length) {
                            found = Arrays.copyOf(found, count * 2);
                        }
                        found[count++] = (int) entry;
                    }
                }
                if (hasEmpty) {
                    break;
                }
                bucket = bucket + 1 == buckets ? 0 : bucket + 1;
            }
        }
        Arrays.sort(found, 0, count);
        int distinct = 0;
        for (int i = 0; i < count; i++) {
            if (distinct == 0 || found[i] != found[distinct - 1]) {
                found[distinct++] = found[i];
            }
        }
        return Arrays.copyOf(found, distinct);
    }

    /** The slot at {@code index}, which a read of one long at its byte holds whole as a slot is at most 55 bits. */
    private long slot(long index) throws IOException {
        final long bit = index * width;
        return (region.readLong(tableBase + (bit >>> 3)) >>> (bit & 7)) & slotMask;
    }

    private void checkEntry(int entry) throws CorruptIndexException {
        if (entry < 0 || entry >= entryCount) {
            throw new CorruptIndexException("plain skip entry [" + entry + "] is outside [0, " + entryCount + ")", region.toString());
        }
    }

    private CorruptIndexException corrupt(int entry, String reason) {
        return new CorruptIndexException("invalid plain skip entry [" + entry + "]: " + reason, region.toString());
    }
}
