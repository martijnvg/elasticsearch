/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.benchmark.index.mapper.batch;

import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SoftDeletesDirectoryReaderWrapper;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.TieredMergePolicy;
import org.apache.lucene.search.Sort;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FSDirectory;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.benchmark.index.mapper.MapperServiceFactory;
import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.columnar.string.ColumnarStringBinaryDocValues;
import org.elasticsearch.columnar.string.PlainStringColumnReader;
import org.elasticsearch.common.TimeBasedKOrderedUUIDGenerator;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.lucene.uid.VersionsAndSeqNoResolver;
import org.elasticsearch.common.lucene.uid.VersionsAndSeqNoResolver.DocIdAndVersion;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.VersionType;
import org.elasticsearch.index.codec.CodecService;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.SourceToParse;
import org.elasticsearch.index.mapper.Uid;
import org.elasticsearch.index.seqno.SequenceNumbers;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.xcontent.XContentType;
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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The {@code _id} of a strict columnar index through the Lucene calls the engine makes: documents parsed by
 * {@link IndexShard#prepareIndex} with the index's real mapper and codec, a version lookup through
 * {@link VersionsAndSeqNoResolver#loadDocIdAndVersion} before each write of an explicit id, {@code addDocuments} for a new id and
 * {@code softUpdateDocuments} for an update, and a soft-deletes reader refreshed every {@link #REFRESH_EVERY} operations. It is
 * meant to set the three ways of serving {@code _id} side by side, on one machine and one build:
 * <ul>
 *     <li>{@code TERMS}: the inverted index, with {@code -Des.columnar_id_bloom_filter_feature_flag_enabled=false}</li>
 *     <li>{@code FILTERS}: the Bloom filters of the doc values column, with no JVM option</li>
 *     <li>{@code TABLE}: the hash table of chunks, with {@code -Des.columnar_id_hash_tag_bits=12}</li>
 * </ul>
 * The {@code setup} parameter names the one the JVM options select, and setup fails if they disagree.
 *
 * <p>Setup loads {@code numDocs} documents and force merges them to one segment, and prints the times and the bytes of each kind
 * of file. The benchmark is one version lookup in that merged segment, of an id that is there or one that is not. Teardown of a
 * {@code PRESENT} run then makes {@code updates} updates of random ids and prints their time.
 *
 * <p>Not covered: the translog, the live version map, replication, and retained soft-deleted documents (merges drop them, as on
 * a single shard with no replicas). So it times the {@code _id} work of indexing, not indexing.
 *
 * <p>Run each setup in its own invocation, for example:
 * <pre>
 * ./gradlew :benchmarks:run --args="ColumnarIdEngineBenchmark -p setup=TERMS \
 *     -jvmArgsAppend -Des.columnar_id_bloom_filter_feature_flag_enabled=false"
 * ./gradlew :benchmarks:run --args="ColumnarIdEngineBenchmark -p setup=FILTERS"
 * ./gradlew :benchmarks:run --args="ColumnarIdEngineBenchmark -p setup=TABLE -jvmArgsAppend -Des.columnar_id_hash_tag_bits=12"
 * </pre>
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@State(Scope.Benchmark)
@Fork(value = 1, jvmArgsPrepend = { "--add-modules=jdk.incubator.vector" }, jvmArgsAppend = { "-Xmx16g" })
@Threads(1)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
public class ColumnarIdEngineBenchmark {

    static {
        BenchmarkLogging.configure();
    }

    private static final String MAPPING = """
        {"_doc":{"properties":{"@timestamp":{"type":"date"},"v":{"type":"keyword"}}}}""";
    private static final long PRIMARY_TERM = 1L;
    /** Operations between refreshes of the reader that lookups use: about a second of indexing, as the default refresh interval. */
    private static final int REFRESH_EVERY = 50_000;
    private static final int QUERY_TERMS = 1 << 14;
    private static final int AUTO_IDS_PER_MILLI = 50;

    /** How {@code _id} is served; the JVM options choose it, and this names it. */
    public enum Layout {
        TERMS,
        FILTERS,
        TABLE
    }

    public enum Ids {
        /** Random ids that a client sets: no order and no runs, and a version lookup before each write. */
        RANDOM_ID,
        /** Auto ids from several coordinating nodes, written append-only with no version lookup, as the engine does. */
        AUTO_ID
    }

    public enum Probe {
        PRESENT,
        ABSENT
    }

    @Param({ "FILTERS" })
    public Layout setup;

    @Param({ "RANDOM_ID", "AUTO_ID" })
    public Ids ids;

    @Param({ "10000000" })
    public int numDocs;

    @Param({ "PRESENT", "ABSENT" })
    public Probe probe;

    @Param({ "200000" })
    public int updates;

    private Path path;
    private Directory directory;
    private MapperService mapperService;
    private IndexWriter writer;
    private DirectoryReader lookupReader;
    private String[] idList;
    private IdSource source;
    private Random random;
    private long seqNo;
    private BytesRef[] terms;
    private int next;

    @Setup(Level.Trial)
    public void setup() throws IOException {
        mapperService = MapperServiceFactory.create(
            MAPPING,
            List.of(),
            Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build()
        );
        checkSetup();
        random = new Random(42);
        source = ids == Ids.RANDOM_ID ? new RandomIds(random) : new AutoIds(random);
        path = Files.createTempDirectory("columnar-id-engine");
        directory = FSDirectory.open(path);
        writer = new IndexWriter(directory, config());

        idList = new String[numDocs];
        final long loadStart = System.nanoTime();
        final long lookupNanos = load();
        final long loaded = System.nanoTime();
        writer.forceMerge(1);
        writer.commit();
        final long merged = System.nanoTime();

        lookupReader = softDeletes(DirectoryReader.open(writer));
        terms = new BytesRef[QUERY_TERMS];
        for (int i = 0; i < QUERY_TERMS; i++) {
            final String id = probe == Probe.PRESENT ? idList[random.nextInt(numDocs)] : source.next();
            terms[i] = Uid.encodeId(id);
            final boolean found = VersionsAndSeqNoResolver.loadDocIdAndVersion(lookupReader, terms[i], true) != null;
            if (found != (probe == Probe.PRESENT)) {
                throw new IllegalStateException("the id [" + id + "] is " + (found ? "found" : "missing") + " for a " + probe + " probe");
            }
        }

        System.out.printf(
            Locale.ROOT,
            "%n[id-engine] setup=%s ids=%s docs=%d load=%d ms (version lookups %d ms) forceMerge=%d ms total=%.1f MB idRegion=%s files=%s%n",
            setup,
            ids,
            numDocs,
            TimeUnit.NANOSECONDS.toMillis(loaded - loadStart),
            TimeUnit.NANOSECONDS.toMillis(lookupNanos),
            TimeUnit.NANOSECONDS.toMillis(merged - loaded),
            totalBytes() / 1e6,
            idRegion(lookupReader),
            filesByExtension()
        );
    }

    /** Fails unless the JVM options select the setup this run is named for. */
    private void checkSetup() {
        final boolean noTerms = mapperService.getIndexSettings().useColumnarIdBloomFilter();
        final boolean table = System.getProperty("es.columnar_id_hash_tag_bits") != null;
        final boolean matches = switch (setup) {
            case TERMS -> noTerms == false && table == false;
            case FILTERS -> noTerms && table == false;
            case TABLE -> noTerms && table;
        };
        if (matches == false) {
            throw new IllegalStateException(
                "setup [" + setup + "] does not match the JVM options: _id has no terms [" + noTerms + "], hash table [" + table + "]"
            );
        }
    }

    private IndexWriterConfig config() {
        final IndexWriterConfig config = new IndexWriterConfig();
        config.setCodec(new CodecService(mapperService, BigArrays.NON_RECYCLING_INSTANCE, null).codec(CodecService.DEFAULT_CODEC));
        config.setSoftDeletesField(Lucene.SOFT_DELETES_FIELD);
        // Merges drop soft-deleted documents, as on a single shard whose retention leases keep no history.
        config.setMergePolicy(new TieredMergePolicy());
        config.setUseCompoundFile(false);
        config.setRAMBufferSizeMB(256);
        final Sort sort = LuceneSink.indexSort(mapperService);
        if (sort != null) {
            config.setIndexSort(sort);
            if (mapperService.getIndexSettings().getIndexVersionCreated().onOrAfter(IndexVersions.INDEX_SORTING_ON_NESTED)) {
                config.setParentField(Engine.ROOT_DOC_FIELD_NAME);
            }
        }
        return config;
    }

    /** Loads the documents, and returns the nanoseconds the version lookups took. */
    private long load() throws IOException {
        DirectoryReader reader = null;
        long lookupNanos = 0;
        try {
            for (int doc = 0; doc < numDocs; doc++) {
                final String id = source.next();
                idList[doc] = id;
                if (ids == Ids.RANDOM_ID) {
                    // An explicit id is looked up before it is written, and a new one is not found.
                    if (doc % REFRESH_EVERY == 0) {
                        reader = refresh(reader);
                    }
                    final long started = System.nanoTime();
                    final DocIdAndVersion found = VersionsAndSeqNoResolver.loadDocIdAndVersion(reader, Uid.encodeId(id), true);
                    lookupNanos += System.nanoTime() - started;
                    if (found != null) {
                        throw new IllegalStateException("a new id [" + id + "] is already there");
                    }
                }
                writer.addDocuments(prepare(id, doc, 1L).docs());
            }
            return lookupNanos;
        } finally {
            IOUtils.close(reader);
        }
    }

    private Engine.Index prepare(String id, int doc, long version) {
        final String json = "{\"@timestamp\":\"2024-01-01T00:00:00Z\",\"v\":\"v" + (doc % 1000) + "\"}";
        final SourceToParse sourceToParse = new SourceToParse(id, new BytesArray(json.getBytes(StandardCharsets.UTF_8)), XContentType.JSON);
        final long assigned = seqNo++;
        final Engine.Index op = IndexShard.prepareIndex(
            mapperService,
            sourceToParse,
            assigned,
            PRIMARY_TERM,
            version,
            VersionType.INTERNAL,
            Engine.Operation.Origin.PRIMARY,
            IndexRequest.UNSET_AUTO_GENERATED_TIMESTAMP,
            false,
            SequenceNumbers.UNASSIGNED_SEQ_NO,
            SequenceNumbers.UNASSIGNED_PRIMARY_TERM,
            System.nanoTime()
        );
        op.parsedDoc().updateSeqID(assigned, PRIMARY_TERM);
        op.parsedDoc().version().setLongValue(version);
        return op;
    }

    /** A reader of the writer's latest state with soft-deleted documents hidden, as the engine's internal reader has. */
    private DirectoryReader refresh(DirectoryReader previous) throws IOException {
        if (previous == null) {
            return softDeletes(DirectoryReader.open(writer));
        }
        final DirectoryReader changed = DirectoryReader.openIfChanged(previous, writer);
        if (changed == null) {
            return previous;
        }
        previous.close();
        return changed;
    }

    private static DirectoryReader softDeletes(DirectoryReader reader) throws IOException {
        return new SoftDeletesDirectoryReaderWrapper(reader, Lucene.SOFT_DELETES_FIELD);
    }

    @Benchmark
    public int versionLookup() throws IOException {
        final BytesRef term = terms[next];
        next = (next + 1) & (QUERY_TERMS - 1);
        final DocIdAndVersion found = VersionsAndSeqNoResolver.loadDocIdAndVersion(lookupReader, term, true);
        return found == null ? -1 : found.docId;
    }

    @TearDown(Level.Trial)
    public void tearDown() throws IOException {
        try {
            if (probe == Probe.PRESENT && updates > 0) {
                update();
            }
        } finally {
            IOUtils.close(lookupReader, writer, directory, mapperService);
            IOUtils.rm(path);
        }
    }

    /** Updates random ids: a version lookup, then a soft update, with a refresh every so often and one at the end. */
    private void update() throws IOException {
        DirectoryReader reader = null;
        long lookupNanos = 0;
        int missed = 0;
        final long started = System.nanoTime();
        try {
            for (int i = 0; i < updates; i++) {
                if (i % REFRESH_EVERY == 0) {
                    reader = refresh(reader);
                }
                final int doc = random.nextInt(numDocs);
                final BytesRef uid = Uid.encodeId(idList[doc]);
                final long lookupStarted = System.nanoTime();
                final DocIdAndVersion found = VersionsAndSeqNoResolver.loadDocIdAndVersion(reader, uid, true);
                lookupNanos += System.nanoTime() - lookupStarted;
                // An id updated since the last refresh is not visible yet; the engine's live version map would know its version.
                if (found == null) {
                    missed++;
                }
                final long version = found == null ? 2L : found.version + 1;
                writer.softUpdateDocuments(
                    new Term(IdFieldMapper.NAME, uid),
                    prepare(idList[doc], doc, version).docs(),
                    Lucene.newSoftDeletesField()
                );
            }
            // The refresh applies the soft deletes of the old versions, which looks each id up in every segment.
            reader = refresh(reader);
        } finally {
            IOUtils.close(reader);
        }
        final long finished = System.nanoTime();
        System.out.printf(
            Locale.ROOT,
            "%n[id-engine] setup=%s ids=%s docs=%d updates=%d time=%d ms (version lookups %d ms, not yet visible %d)%n",
            setup,
            ids,
            numDocs,
            updates,
            TimeUnit.NANOSECONDS.toMillis(finished - started),
            TimeUnit.NANOSECONDS.toMillis(lookupNanos),
            missed
        );
    }

    private long totalBytes() throws IOException {
        long bytes = 0;
        for (String file : directory.listAll()) {
            bytes += directory.fileLength(file);
        }
        return bytes;
    }

    /** The bytes of the index by file extension, so the terms of _id show where they are kept. */
    private Map<String, Long> filesByExtension() throws IOException {
        final Map<String, Long> bytes = new TreeMap<>();
        for (String file : directory.listAll()) {
            final int dot = file.lastIndexOf('.');
            final String extension = dot < 0 ? file : file.substring(dot + 1);
            bytes.merge(extension, directory.fileLength(file), Long::sum);
        }
        return bytes;
    }

    /** The skip region of the _id doc values column of each segment, as kind:bytes. */
    private static String idRegion(DirectoryReader reader) throws IOException {
        final StringBuilder region = new StringBuilder();
        for (LeafReaderContext leaf : reader.leaves()) {
            final BinaryDocValues values = leaf.reader().getBinaryDocValues(IdFieldMapper.NAME);
            if (values instanceof ColumnarStringBinaryDocValues columnar && columnar.reader() instanceof PlainStringColumnReader plain) {
                region.append(plain.skipRegionDescription());
            } else {
                region.append(values == null ? "no-doc-values" : values.getClass().getSimpleName());
            }
            region.append(' ');
        }
        return region.toString().trim();
    }

    /** Makes ids in the order a shard receives them. */
    private interface IdSource {
        String next();
    }

    private record RandomIds(Random random) implements IdSource {
        @Override
        public String next() {
            return UUIDs.randomBase64UUID(random);
        }
    }

    /** Auto ids from four coordinating nodes, in bursts of 20 to 200, as the items of concurrent bulk requests arrive. */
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
        public String next() {
            if (made++ % AUTO_IDS_PER_MILLI == 0) {
                now.incrementAndGet();
            }
            if (burstLeft-- <= 0) {
                current = generators[random.nextInt(COORDINATORS)];
                burstLeft = 20 + random.nextInt(181);
            }
            return current.getBase64UUID();
        }
    }
}
