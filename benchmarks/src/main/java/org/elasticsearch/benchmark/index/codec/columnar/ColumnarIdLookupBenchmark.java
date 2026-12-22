/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.benchmark.index.codec.columnar;

import org.apache.lucene.codecs.DocValuesFormat;
import org.apache.lucene.document.BinaryDocValuesField;
import org.apache.lucene.document.Document;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LogByteSizeMergePolicy;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.MMapDirectory;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.columnar.ColumNARDocValuesFormat;
import org.elasticsearch.columnar.ColumnarFieldType;
import org.elasticsearch.columnar.FormatVersion;
import org.elasticsearch.columnar.numeric.NumericPipeline;
import org.elasticsearch.columnar.string.ColumnarStringBinaryDocValues;
import org.elasticsearch.columnar.string.DictionaryPolicy;
import org.elasticsearch.columnar.string.PlainStringColumnReader;
import org.elasticsearch.columnar.string.StringColumnOptions;
import org.elasticsearch.columnar.string.StringColumnOptionsSelector;
import org.elasticsearch.columnar.string.StringColumnReader;
import org.elasticsearch.columnar.string.SummaryPolicy;
import org.elasticsearch.columnar.substrate.ChunkBounds;
import org.elasticsearch.columnar.substrate.ChunkCodec;
import org.elasticsearch.common.TimeBasedKOrderedUUIDGenerator;
import org.elasticsearch.index.codec.Elasticsearch96Codec;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.Comparator;
import java.util.Locale;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

/**
 * Looks up {@code _id} values in one merged segment of a ColumNAR column written with the options the {@code _id} of a
 * strict columnar index takes: no dictionary, the delta codec, 8 KB chunks and 16-bit chunk filters with group and
 * segment filters ({@code FILTERS}), or the same with a hash table of chunks in place of the filters
 * ({@code HASH_TABLE_*}). Both layouts keep the intervals where they rule out well, so time-ordered ids should look the
 * same in both, and random ids show the difference.
 *
 * <p>{@link #versionLookup} walks every match to the end, as a version lookup does to find the last live document, and
 * {@link #seekExact} stops at the first, as {@code TermsEnum#seekExact} does. Setup prints the layout the writer chose,
 * the bytes of the skip index and the doc values, and how long the flushes and the merge took.
 *
 * <p>Run with:
 * <pre>
 * ./gradlew :benchmarks:run --args="ColumnarIdLookupBenchmark -p numDocs=1000000,10000000 -rf json -rff columnar-id-lookup.json"
 * </pre>
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@State(Scope.Benchmark)
@Fork(value = 1, jvmArgsPrepend = { "--add-modules=jdk.incubator.vector" }, jvmArgsAppend = { "-Xmx12g" })
@Threads(1)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
public class ColumnarIdLookupBenchmark {

    static {
        BenchmarkLogging.configure();
    }

    private static final String FIELD = "_id";
    private static final int ID_BYTES = 15;
    /** Terms a run cycles through: enough that a lookup does not find its chunk hot from the one before. */
    private static final int QUERY_TERMS = 1 << 14;
    /** Auto ids the shard receives in each millisecond, about 50k a second. */
    private static final int AUTO_IDS_PER_MILLI = 50;

    public enum Layout {
        FILTERS(0),
        HASH_TABLE_8(8),
        HASH_TABLE_12(12);

        final int tagBits;

        Layout(int tagBits) {
            this.tagBits = tagBits;
        }
    }

    public enum Ids {
        /** Random 15-byte ids, as a client that sets its own random ids sends: no order and no runs. */
        RANDOM_ID,
        /** Ids from {@link TimeBasedKOrderedUUIDGenerator} on several coordinating nodes, as an append-only load makes. */
        AUTO_ID
    }

    public enum Probe {
        PRESENT,
        ABSENT
    }

    @Param({ "FILTERS", "HASH_TABLE_8", "HASH_TABLE_12" })
    public Layout layout;

    @Param({ "RANDOM_ID", "AUTO_ID" })
    public Ids ids;

    @Param({ "1000000", "10000000" })
    public int numDocs;

    @Param({ "PRESENT", "ABSENT" })
    public Probe probe;

    private Path path;
    private Directory directory;
    private DirectoryReader directoryReader;
    private StringColumnReader reader;
    private BytesRef[] terms;
    private int next;

    @Setup(Level.Trial)
    public void setup() throws IOException {
        final Random random = new Random(42);
        final byte[] values = new byte[numDocs * ID_BYTES];
        final IdSource source = ids == Ids.RANDOM_ID ? new RandomIds(random) : new AutoIds(random);
        for (int doc = 0; doc < numDocs; doc++) {
            source.next(values, doc * ID_BYTES);
        }

        terms = new BytesRef[QUERY_TERMS];
        for (int i = 0; i < QUERY_TERMS; i++) {
            final byte[] term = new byte[ID_BYTES];
            if (probe == Probe.PRESENT) {
                System.arraycopy(values, random.nextInt(numDocs) * ID_BYTES, term, 0, ID_BYTES);
            } else {
                // The ids after the last one written, as an append-only load asks about: random ones for random ids.
                source.next(term, 0);
            }
            terms[i] = new BytesRef(term);
        }

        path = Files.createTempDirectory("columnar-id-lookup");
        directory = new MMapDirectory(path);
        final long started = System.nanoTime();
        write(values);
        final long written = System.nanoTime();
        merge();
        final long merged = System.nanoTime();

        directoryReader = DirectoryReader.open(directory);
        if (directoryReader.leaves().size() != 1) {
            throw new IllegalStateException("expected one segment, got " + directoryReader.leaves().size());
        }
        reader = ((ColumnarStringBinaryDocValues) directoryReader.leaves().get(0).reader().getBinaryDocValues(FIELD)).reader();
        final String region = reader instanceof PlainStringColumnReader plain ? plain.skipRegionDescription() : "not plain";

        // Every present id is found and no absent one is, or the numbers below describe a broken layout.
        long found = 0;
        for (BytesRef term : terms) {
            if (lastMatch(term) >= 0) {
                found++;
            }
        }
        final long expected = probe == Probe.PRESENT ? QUERY_TERMS : 0;
        if (found != expected) {
            throw new IllegalStateException("found " + found + " of " + QUERY_TERMS + " terms, expected " + expected);
        }

        System.out.printf(
            Locale.ROOT,
            "%n[id-lookup] layout=%s ids=%s docs=%d region(kind:bytes)=%s region B/id=%.3f skipIndex=%d docValues=%d "
                + "flush=%d ms merge=%d ms%n",
            layout,
            ids,
            numDocs,
            region,
            regionBytes(region) / (double) numDocs,
            filesBytes(".cns"),
            filesBytes(".cnd", ".cna", ".cnl", ".cnn", ".cnm", ".cns"),
            TimeUnit.NANOSECONDS.toMillis(written - started),
            TimeUnit.NANOSECONDS.toMillis(merged - written)
        );
    }

    /** One lookup that walks every match, as a version lookup does to find the last live document. */
    @Benchmark
    public int versionLookup() throws IOException {
        return lastMatch(nextTerm());
    }

    /** One lookup that stops at the first match, as {@code TermsEnum#seekExact} does. */
    @Benchmark
    public int seekExact() throws IOException {
        return reader.matchTerm(nextTerm()).nextDoc();
    }

    private BytesRef nextTerm() {
        final BytesRef term = terms[next];
        next = (next + 1) & (QUERY_TERMS - 1);
        return term;
    }

    private int lastMatch(BytesRef term) throws IOException {
        final DocIdSetIterator matches = reader.matchTerm(term);
        int last = -1;
        for (int doc = matches.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = matches.nextDoc()) {
            last = doc;
        }
        return last;
    }

    private StringColumnOptions options() {
        final StringColumnOptions base = StringColumnOptions.DEFAULT.withPolicies(DictionaryPolicy.NONE, SummaryPolicy.NONE)
            .withSingleValued(true);
        final StringColumnOptions.Sizes sizes = base.sizes();
        // As PerFieldFormatSupplier writes the _id of a strict columnar index.
        return base.withChunkCodec(ChunkCodec.DELTA_ZSTD)
            .withSizes(
                new StringColumnOptions.Sizes(
                    sizes.valuesPerBlock(),
                    new ChunkBounds(8 * 1024, Integer.MAX_VALUE / 2),
                    sizes.escapeChunks(),
                    sizes.packedOrdinalBlockSize(),
                    sizes.compressedOrdinalBlockSize(),
                    sizes.escapeRankBlockSize(),
                    sizes.slotCountsBlockSize(),
                    sizes.lengthBlockSize()
                )
            )
            .withMembershipFilter(16)
            .withMembershipSegmentFilter(true)
            .withMembershipHashTable(layout.tagBits);
    }

    private IndexWriterConfig config() {
        final DocValuesFormat format = new ColumNARDocValuesFormat(
            (fieldName, fieldType) -> NumericPipeline::defaultPipeline,
            field -> ColumnarFieldType.STRING,
            ColumNARDocValuesFormat.DEFAULT_BLOCK_SIZE,
            StringColumnOptionsSelector.always(options()),
            FormatVersion.CURRENT
        );
        final IndexWriterConfig config = new IndexWriterConfig().setCodec(new Elasticsearch96Codec() {
            @Override
            public DocValuesFormat getDocValuesFormatForField(String field) {
                return format;
            }
        }).setUseCompoundFile(false);
        config.setRAMBufferSizeMB(256);
        return config;
    }

    /** Writes the ids as the segments the RAM buffer flushes, with no merge, so the flushes are timed alone. */
    private void write(byte[] values) throws IOException {
        final IndexWriterConfig config = config();
        config.setMergePolicy(NoMergePolicy.INSTANCE);
        try (IndexWriter writer = new IndexWriter(directory, config)) {
            final BytesRef value = new BytesRef(values, 0, ID_BYTES);
            final BinaryDocValuesField field = new BinaryDocValuesField(FIELD, value);
            final Document document = new Document();
            document.add(field);
            for (int doc = 0; doc < numDocs; doc++) {
                value.offset = doc * ID_BYTES;
                writer.addDocument(document);
            }
            writer.commit();
        }
    }

    /** Merges the segments into one, keeping document order, as a force merge of the index does. */
    private void merge() throws IOException {
        final IndexWriterConfig config = config();
        config.setMergePolicy(new LogByteSizeMergePolicy());
        config.getMergePolicy().setNoCFSRatio(0.0);
        try (IndexWriter writer = new IndexWriter(directory, config)) {
            writer.forceMerge(1);
        }
    }

    private long filesBytes(String... extensions) throws IOException {
        long bytes = 0;
        for (String file : directory.listAll()) {
            for (String extension : extensions) {
                if (file.endsWith(extension)) {
                    bytes += directory.fileLength(file);
                }
            }
        }
        return bytes;
    }

    private static long regionBytes(String region) {
        final int colon = region.indexOf(':');
        return colon < 0 ? 0 : Long.parseLong(region.substring(colon + 1));
    }

    @TearDown(Level.Trial)
    public void tearDown() throws IOException {
        directoryReader.close();
        directory.close();
        try (Stream<Path> files = Files.walk(path)) {
            files.sorted(Comparator.reverseOrder()).forEach(file -> {
                try {
                    Files.deleteIfExists(file);
                } catch (IOException e) {
                    throw new AssertionError(e);
                }
            });
        }
    }

    /** Makes the ids, in the order a shard receives them. */
    private interface IdSource {
        void next(byte[] into, int offset);
    }

    private static final class RandomIds implements IdSource {
        private final Random random;
        private final byte[] id = new byte[ID_BYTES];

        RandomIds(Random random) {
            this.random = random;
        }

        @Override
        public void next(byte[] into, int offset) {
            random.nextBytes(id);
            System.arraycopy(id, 0, into, offset, ID_BYTES);
        }
    }

    /**
     * Auto ids from {@link #COORDINATORS} coordinating nodes, each with its own MAC and counter, that reach the shard in
     * bursts of 20 to 200, as the items of concurrent bulk requests do. One node alone makes ids that ascend in byte order,
     * which writes no skip region at all and is not what a shard sees.
     */
    private static final class AutoIds implements IdSource {
        private static final int COORDINATORS = 4;
        private final AtomicLong now = new AtomicLong(1_766_000_000_000L);
        private final TimeBasedKOrderedUUIDGenerator[] generators = new TimeBasedKOrderedUUIDGenerator[COORDINATORS];
        private final Random random;
        private TimeBasedKOrderedUUIDGenerator current;
        private int burstLeft;
        private long made;

        AutoIds(Random random) {
            this.random = random;
            for (int i = 0; i < COORDINATORS; i++) {
                final byte[] mac = new byte[6];
                random.nextBytes(mac);
                final int sequence = random.nextInt();
                generators[i] = new TimeBasedKOrderedUUIDGenerator(now::get, () -> sequence, () -> mac);
            }
        }

        @Override
        public void next(byte[] into, int offset) {
            if (made++ % AUTO_IDS_PER_MILLI == 0) {
                now.incrementAndGet();
            }
            if (burstLeft-- <= 0) {
                current = generators[random.nextInt(COORDINATORS)];
                burstLeft = 20 + random.nextInt(181);
            }
            final byte[] id = Base64.getUrlDecoder().decode(current.getBase64UUID());
            if (id.length != ID_BYTES) {
                throw new IllegalStateException("an auto id has " + id.length + " bytes");
            }
            System.arraycopy(id, 0, into, offset, ID_BYTES);
        }
    }
}
