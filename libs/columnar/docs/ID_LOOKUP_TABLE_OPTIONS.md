# `_id` lookup tables for strict columnar indices: three options

Date: 2026-12-22. Context: PR #171182, "Serve _id from Bloom filters in strict columnar indices".
Prototype: branch `parker/columnar-id-hash-index`, built on top of the PR:

- `d526050a2f36`: the Option 1 table, its tests, and the library benchmark `ColumnarIdLookupBenchmark`.
- `9cfd32beda27`: the switch `-Des.columnar_id_hash_tag_bits=12`, which turns the table on for `_id`.
- `71868aeb499d`: the engine-path benchmark `ColumnarIdEngineBenchmark` (results in section 9).

This document explains three ways to find the chunks that may hold an `_id`. Each option builds on the
one before it. All three use the same small example, so you can compare them directly.

- **Option 1** is built in Java and benchmarked.
- **Options 2 and 3** exist only in a Python simulation, which is not in the repository (see section 11).

---

## 1. The problem

The PR removes the inverted index for `_id`. The ids live only in a doc values column, in compressed
chunks of about 8 KB. To find an id, the column uses a skip structure that names the chunks that may hold it:

- **Intervals**, where the ids come in runs (auto ids). These are small (about 0.1 B/id) and they work well.
- **Bloom filters**, where they do not (random or user-provided ids). There are three levels: one filter
  for the segment, one for each group of 32 chunks, and one for each chunk. They take 16 + 16 + 8 bits,
  or about **5.09 B/id**.

The filters have no order, so a lookup tests the group filters one by one. A version lookup also walks
to the end of the segment. `PerThreadIDVersionAndSeqNoLookup.getDocID` calls `nextDoc()` until
`NO_MORE_DOCS`, to find the highest live document. So **a present-id lookup probes every group filter
in the segment**, and its cost grows with the segment size.

Measured with `ColumnarIdLookupBenchmark`: library level, one merged segment, random 15-byte ids,
the PR's `_id` options.

| Docs | Lookup | PR filters | Option 1 (12-bit tags) |
|---|---|---|---|
| 10M | present, walk to end | 50.6 µs | 12.8 µs |
| 30M | present, walk to end | **165.5 µs** | **12.6 µs** |
| 30M | present, stop at first match | 88.9 µs | 8.2 µs |
| 30M | absent | 4.52 µs | 0.34 µs |
| 30M | skip region size | 5.09 B/id (153 MB) | 4.14 B/id (124 MB) |

**Goal:** an O(1) lookup that is no larger than the filters, and simple enough to maintain.

---

## 2. Common ground for all options

### What the structure does

The structure never holds the ids. It only names **candidate chunks**. The reader decodes each
candidate chunk and compares the real bytes.

- A wrong candidate costs one wasted chunk decode, about **12 µs**.
- A missing candidate is a bug. It makes an existing id look absent.

### The hash

Every option uses `Hash64.ofBytes`, the first 64 bits of murmur3. This is the same hash the filters
use. Different bit ranges serve different purposes: the high 32 bits pick the home, and the low bits
give a short **tag**. A tag is a few bits of the hash, kept to rule out most wrong entries without
decoding a chunk.

### One entry for each (id, chunk) pair

If an id appears twice in one chunk, it counts once. If it appears in two chunks, it gets two entries.

### The same `_id` can be in several chunks

There is at most one *live* document for each `_id`. But a segment can also hold:

- old versions, soft-deleted but kept by `SoftDeletesRetentionMergePolicy` for history;
- delete tombstones, which carry the `_id`;
- nested children, which carry the parent's `_id`.

A normal index drops the `_id` postings of deleted documents at merge time, with
`PrunePostingsMergePolicy`. The PR skips that step, because the `_id` doc values must keep the old
values. So **a lookup must return every candidate chunk. It cannot stop at the first match.**

### The table is written once

A segment's table is built once, at flush or at merge, and never changes. There are no deletes and no
resizes. This lets the writer sort entries before it places them, which Options 2 and 3 depend on.

### Running example

8 entries in 4 chunks. The second A is an old version of A in another chunk.

| Entry | Value | Chunk | Tag (8 bits, hex) |
|---|---|---|---|
| 1 | A | 0 | 3A |
| 2 | B | 0 | 91 |
| 3 | C | 1 | 5C |
| 4 | D | 1 | 07 |
| 5 | E | 2 | E2 |
| 6 | F | 2 | 44 |
| 7 | G | 3 | B8 |
| 8 | A | 3 | 3A |

Entries arrive in this order. Each option sizes its table in its own way, so each section gives the
home of each entry for that option. The two A entries always share a home, because they have the
same hash.

---

## 3. Option 1: bucketed open addressing (built and benchmarked)

### Layout

The region is four parts, one after the other:

```
directory   12 bytes per chunk: first slot (long), first doc (int)
slots       buckets × 4 slots, bit-packed with no gaps
padding     8 zero bytes, so a long read at the last slot stays inside the region
trailer     tagBits, entryBits, buckets (3 ints)
```

Each **slot** has `t + e` bits:

```
 high bits                low bits
┌─────────────┬────────────────────┐
│ tag (t bits)│ chunk + 1 (e bits) │      all zeros = empty slot
└─────────────┴────────────────────┘
```

- `e` is the number of bits needed for the chunk count: 16 at 30M ids, which is about 55k chunks.
- A **bucket** is 4 slots. There are `ceil(n / (4 × 0.85))` buckets, so the table is 85% full.
- Slots are packed back to back. A slot can cross a byte boundary. The reader reads one long at the
  slot's byte, shifts, and masks. A slot is at most 55 bits, so one long always holds it.

### Build

1. The home bucket is `((hash >>> 32) × buckets) >>> 32`.
2. Put the entry in the first empty slot of its home bucket.
3. If the bucket is full, try the next bucket, and wrap at the end. This is linear probing, one
   bucket at a time.

### Lookup

1. Read the home bucket. Every slot with the same tag gives a candidate chunk.
2. If the bucket has an empty slot, stop. Otherwise read the next bucket and repeat.

**Why the stop is safe.** An insert stops at the first bucket with space. Slots fill up but never
empty. So if a bucket has an empty slot now, it also had one when every earlier entry was inserted.
No entry can sit past it.

### Example

3 buckets × 4 slots. Homes: A→1, B→0, C→1, D→2, E→0, F→1, G→1, and the second A→1.

Insert in arrival order. Bucket 1 is full after G, so the second A moves on to bucket 2.

```
bucket 0:  [B c0 91] [E c2 E2] [ empty ] [ empty ]
bucket 1:  [A c0 3A] [C c1 5C] [F c2 44] [G c3 B8]      full
bucket 2:  [D c1 07] [A c3 3A] [ empty ] [ empty ]
```

- **Lookup A** (home 1, tag 3A): bucket 1 gives chunk 0. Bucket 1 is full, so read bucket 2, which
  gives chunk 3. Bucket 2 has an empty slot, so stop. The candidates are chunks 0 and 3.
- **Lookup X** (absent, home 0): no tag matches in bucket 0. It has an empty slot, so stop.
- **Lookup Y** (absent, home 1): bucket 1 is full, so read bucket 2 as well. This is the long walk
  that hurts at real sizes.

### Results

| | Size | Absent: slots read (p99) | Absent: false decodes | Present: slots read (p99) |
|---|---|---|---|---|
| 12-bit tags | 4.14 B/id (measured) | 24 (168) | 0.55% | 30 (184) |
| 8-bit tags | 3.55 B/id (measured) | 24 (168) | 8.8% | 30 (184) |
| 12-bit tags, 20% duplicate ids | | 34 (236) | 0.75% | 41 (260) |

Slot counts and false decodes come from the simulation. The simulation predicts absent latencies of
0.37 µs (12-bit) and 1.36 µs (8-bit). The benchmark measured 0.34 µs and 1.45 µs.

### Strengths and weaknesses

- **+** Simple, and already built, tested and benchmarked.
- **+** Lookups are flat with segment size, about 13x faster than the PR at 30M ids.
- **−** At 85% load, linear probing makes long clusters. A lookup reads about 24 to 30 slots, up to
  260 with duplicate ids.
- **−** Buckets give nothing here. A flat table reads about the same number of slots (22 against
  24 for absent ids). Buckets help only when one is a single aligned read, or with two-choice hashing,
  and this layout has neither.
- **−** 8-bit tags are too weak. The walk compares about 24 tags, so about 9% of absent lookups
  decode a chunk by mistake.

---

## 4. Option 2: ordered table (builds on Option 1)

Option 1 walks far because the entries of one home are mixed with entries from other homes. The walk
cannot tell when it has passed its own entries. Option 2 fixes this with four changes:

1. **Flat slots.** Drop the buckets, because they did not help.
2. **Insert sorted by home.** The table is written once, so the writer can sort first. A counting sort
   on the home works. Along any run of full slots, the homes then only go up.
3. **A 4-bit displacement in each slot:** how far the slot is from its home. It stops at 15, which
   means "15 or more". The reader works out each slot's home as `position − displacement`.
4. **A new stop rule.** Stop at an empty slot, **or** at the first slot whose home is past ours.
   Compare tags only on slots whose home is ours.

```
┌─────────────┬────────────────────┬────────────────────┐
│ tag (t bits)│ displacement (4)   │ chunk + 1 (e bits) │
└─────────────┴────────────────────┴────────────────────┘
```

The table has `ceil(n / 0.85)` slots, plus a few spare slots at the end, so runs never wrap around.

### Why the stop is safe

All entries with home h were inserted before any entry with home greater than h. They took the first
free slots from h onward. So once the walk sees a slot with a home past h, no entry with home h can
come after it.

**Saturated slots.** A displacement of 15 means the home is at or before `position − 15`. If that is
before our home, skip the slot. Otherwise the home is unknown: compare the tag and keep going. The
walk never stops on a saturated slot, because going on is always safe.

### Example

10 slots. Homes: A→3, B→0, C→3, D→6, E→1, F→4, G→3, and the second A→3.

Sorted by home: B, E, A (chunk 0), C, G, A (chunk 3), F, D.

```
slot:   0      1      2      3       4      5      6       7      8      9
entry:  B c0   E c2   empty  A c0    C c1   G c3   A c3    F c2   D c1   empty
home:   0      1             3       3      3      3       4      6
disp:   0      0             0       1      2      3       3      2
```

- **Lookup A** (home 3, tag 3A): slot 3 matches (chunk 0). Slots 4 and 5 have home 3 but other tags.
  Slot 6 matches (chunk 3). Slot 7 has home 4, past 3, so stop. That is 5 reads, and the candidates
  are chunks 0 and 3.
- **Lookup X** (absent, home 4): slots 4, 5 and 6 have home 3, so skip them without comparing tags.
  Slot 7 has home 4, so compare its tag: no match. Slot 8 has home 6, so stop.
- **Lookup Y** (absent, home 2): slot 2 is empty, so stop after 1 read.

Plain linear probing in arrival order would walk from slot 3 or 4 all the way to the empty slot 9.

### Results (simulation)

| | Size | Absent: slots (p99) | Absent: false decodes | Present: slots (p99) | Present: false decodes |
|---|---|---|---|---|---|
| 8-bit tags, load 0.85 | 4.12 B/id | 4.4 (16) | 0.42% | 5.5 (17) | 0.44% |
| 12-bit tags, load 0.85 | 4.71 B/id | 4.4 (16) | 0.03% | 5.5 (17) | 0.03% |
| 8-bit tags, load 0.75 | 4.67 B/id | 2.9 (10) | 0.29% | 3.9 (11) | 0.30% |
| 8-bit tags, load 0.85, 20% duplicates | | 6.7 (55) | 0.73% | 8.1 (65) | 0.92% |

### Strengths and weaknesses

- **+** A small change to Option 1: sort, add one field, change the stop rule.
- **+** The same size as Option 1 with 12-bit tags (4.12 B/id), and about 5x fewer bytes read.
- **+** Tags are compared only on slots of the same home, so 8-bit tags are enough.
- **−** The saturated-slot rule is the one subtle part to get right.
- **−** Many duplicate ids at load 0.85 lengthen the tail (p99 of 55 to 65). Load 0.75 fixes this, at
  13% more space.

---

## 5. Option 3: unchained table with filters (builds on Option 2)

Option 2 already stores each home's entries together, in order. Option 3 takes two more steps:

1. **Drop the empty slots and the displacements.** Store each home's run of entries directly after the
   previous one, and keep a small index of where each run starts. This is the "unchained" layout from
   Birler et al. It works because the table is written once.
2. **Add a 16-bit filter for each home.** It is the OR of a sparse mask for each of the home's entries.
   Most absent ids stop at the filter, before they read any entry.

With **two entries per home on average**, the filter costs only 8 bits per entry.

### Layout

```
filters   16 bits per home: OR of the masks of that home's entries
offsets   32-bit start for each block of 64 homes, plus a 3-bit count for each home
entries   chunk (e bits) + tag (8 bits), sorted by home, no gaps: 3 bytes each at 30M ids
```

The number of homes is `ceil(n / 2)`. Each hash is cut into three parts that do not overlap:

| Hash bits | Used for |
|---|---|
| high 32 bits | home: `((hash >>> 32) × homes) >>> 32` |
| bits 16 to 26 | mask: an index into a fixed table of 2,048 16-bit masks. 1,820 have 4 bits set, 228 have 3 |
| low 8 bits | entry tag |

**The mask table.** These are 16-bit masks with only 3 or 4 bits set. A union of a few of them stays
sparse, so a filter that covers about 2 entries still rejects most other masks. A dense tag, with about
half its bits set, would fill the filter after 2 or 3 entries.

**Offsets.** To find home h's run, take the start of h's block of 64 homes, then add the counts of
the homes before h in that block. A count of 0 to 6 fits in 3 bits, and 7 marks an escape for a long run.
At 2 entries per home, about 0.5% of homes need the escape. Counts of only 2 bits would not work:
32% of homes have 3 or more entries.

### Build (two passes, no sorting)

1. Count the entries for each home.
2. Add up the counts to get each run's start, and write the offsets.
3. Put each entry at its place, and OR its mask into its home's filter.

### Lookup

1. Read `filters[home]`. If the mask is not fully inside it, **stop**.
2. Otherwise, find the run from the offsets and read its entries, about 3 for a present id.
3. Every entry with the same tag gives a candidate chunk.

### Example

4 homes. Homes and masks:

| Entry | Home | Mask (bits set) | Tag |
|---|---|---|---|
| A, chunk 0 | 1 | 1, 4, 9, 12 | 3A |
| B, chunk 0 | 3 | 0, 5, 6, 14 | 91 |
| C, chunk 1 | 1 | 2, 4, 7, 13 | 5C |
| D, chunk 1 | 0 | 3, 8, 10, 15 | 07 |
| E, chunk 2 | 3 | 1, 2, 11, 14 | E2 |
| F, chunk 2 | 1 | 0, 6, 9, 13 | 44 |
| G, chunk 3 | 3 | 5, 7, 10, 12 | B8 |
| A, chunk 3 | 1 | 1, 4, 9, 12 | 3A |

Counts per home: [1, 4, 0, 3]. Run starts: [0, 1, 5, 5].

```
home:     0               1                              2        3
filter:   {3,8,10,15}     {0,1,2,4,6,7,9,12,13}          {}       {0,1,2,5,6,7,10,11,12,14}
start:    0               1                              5        5

entries:  [0] D c1 07 | [1] A c0 3A [2] C c1 5C [3] F c2 44 [4] A c3 3A | [5] B c0 91 [6] E c2 E2 [7] G c3 B8
          home 0      | home 1                                          | home 3   (home 2 is empty)
```

- **Lookup A** (home 1, mask {1,4,9,12}): the filter has all 4 bits, so read entries 1 to 4. Tag 3A
  matches entries 1 and 4, so the candidates are chunks 0 and 3.
- **Lookup X** (absent, home 2): the filter is empty, so stop. That is one read of 2 bytes.
- **Lookup Y** (absent, home 3, mask {0,3,9,14}): the filter has no bit 3 and no bit 9, so stop.
- **Lookup Z** (absent, home 1, mask {2,6,9,12}, tag 5D): the filter has all 4 bits, which is a
  false positive. Read entries 1 to 4. No tag is 5D, so **no chunk is decoded**.

The filter and the tag work in layers. The filter stops most absent ids with one read, and the tag
stops most of the rest.

### Why 2 entries per home

| | 1 per home | 2 per home |
|---|---|---|
| Filter cost per entry | 16 bits | 8 bits |
| Entries read per absent lookup (after the filter) | 0.04 | 0.23 |
| Entries read for a present id | about 2 | about 3 |
| False decodes, absent (8-bit tags) | 0.02% | 0.10% |

### Size at 30M ids

| Part | Bits per entry |
|---|---|
| Filter (16 bits ÷ 2 entries) | 8 |
| Offsets (3-bit count ÷ 2, plus a 32-bit start per 64 homes) | about 1.75 |
| Chunk | 16 |
| Tag | 8 |
| **Total** | **about 33.8 bits, or about 4.2 B/id** |

### Results (simulation)

| | Size | Absent: reads (p99) | Absent: false decodes | Present: reads (p99) | Present: false decodes |
|---|---|---|---|---|---|
| 2 per home, 8-bit tags | 4.19 B/id | 1.2 (6) | 0.10% | 4.0 (8) | 0.75% |
| Same, 20% duplicates | | 1.2 (6) | 0.06% | 4.2 (10) | 0.80% |
| 2 per home, 4-bit tags | 3.69 B/id | 1.2 (6) | 1.4% | 4.0 (8) | 12% |
| 1 per home, no tags | 4.26 B/id | 1.0 (3) | 4.3% | 3.0 (6) | 101% |

The last row shows why entries need a tag. Without one, a present lookup decodes every chunk in its run.

### Strengths and weaknesses

- **+** Most absent ids read one 2-byte filter, and nothing else.
- **+** The fewest false decodes and the shortest tail of all three options.
- **+** Duplicates do not hurt it. Copies of an id share a home, a mask and a tag, so they only make
  the run longer.
- **+** The build is two simple passes, and the size is known in advance from the entry count.
- **+** It follows a published design (Birler et al., the unchained hash table).
- **−** The most code: three arrays, a table of 2,048 constants, an offset index with an escape for
  long runs, and a two-pass build.
- **−** A filter pass costs about 3 reads: the filter, the offsets block, and the run.
- **−** The offsets are modeled in the simulation, not built. The real size may differ a little from
  the estimate.

---

## 6. Ideas we considered and set aside

| Idea | Why we set it aside |
|---|---|
| Flat open addressing (Option 1 without buckets) | It reads the same number of slots as Option 1. It is only a simplification. |
| Lower load in Option 1 | Shorter walks, but more space. Option 2 gets shorter walks with no extra space. |
| Overflow bit per bucket | It cut buckets read only from 6.1 to 4.9, because the clusters stay long. |
| **A**: OR each new entry's mask into every slot on its probe path; stop when the mask is missing | Correct, and absent walks are short. But it needs sparse masks (dense tags fill up), and each slot then needs a 16-bit path filter, an identity tag and the chunk: 5.9 to 6.7 B/id, more than the PR's filters. Duplicates make its tail long (p99 of 113 to 147). |
| **B** alone: sparse 16-bit masks as the per-slot tag | A sparse mask helps only when a field covers several entries. For one entry, an exact tag is better: 11 exact bits give about 1/2048, and a 4-of-16 mask gives about 1/1820 in 16 bits. |
| **C** with linked chains and the first entry inline | Collisions are common, not rare. At 0.85 entries per home, 21% of homes have 2 or more and 43% are empty. The table is written once, so Option 3's back-to-back runs replace the pointers. |

---

## 7. Prior art

The parts of these designs are well known. Their combination is less common: a hash index that keeps no
keys and maps each key to a compressed chunk, inside the skip index of a column. This section lists the
closest known work, and then explains why the combination is rare and why it fits `_id`.

The references are at the end of this section. I checked the authors, venues and years. For papers I did
not read in full, the descriptions come from their abstracts and from secondary sources.

### 7.1 Filters for each block: what the PR does

- **Min/max per block** (zone maps) is the most common way to skip blocks. It works only when values
  are sorted or clustered. Random ids are neither.
- **A Bloom filter for each block** is also common:
  - Parquet has a split block Bloom filter for each column chunk [1]. It descends from the blocked
    Bloom filter of Putze, Sanders and Singler [2]. The PR's filters use the same geometry.
  - ClickHouse has skip indexes (`minmax`, `set`, `bloom_filter`) for each granule of rows [3].
- **Apache Hudi** is a real case of the problem in section 1 [4]. Hudi found the files for an upsert with
  a Bloom filter and a key range for each file. Version 0.14.0 added a record-level index, which maps each
  record key to its file group. Hudi reports 4 to 10 times faster index lookups. The record-level index
  stores full keys, so it does not save space as our table does.

### 7.2 Maps from a key to a small value, with no keys

- **Bloomier filter** (Chazelle, Kilian, Rubinfeld and Tal) [5]. It extends Bloom filters from sets to
  functions: it maps each key to a value and stores no keys. It is built once, for a fixed set of keys.
  This is the theory behind "key → chunk with no keys".
- **Retrieval structures**, for example BuRR (Dillinger, Hübschle-Schneider, Sanders and Walzer) [6].
  These are compact static functions, with a reported space overhead below 1%. With a fingerprint added,
  they can also act as a filter. They are a more compact way to build Option 3's mapping, at the cost of a
  more complex build.
- **Fingerprint tables**: the cuckoo filter (Fan, Andersen, Kaminsky and Mitzenmacher) [7] and the counting
  quotient filter (Pandey, Bender, Johnson and Patro) [8]. These keep short fingerprints in hash table
  slots, not keys. Options 1 and 2 are simple fingerprint tables with a chunk number added to each slot.

### 7.3 Small indexes that check the key in the data: key-value stores

These systems keep a very small index in memory, keep the keys only in the data, and read the data to
check a hit. That is the same trade-off as ours.

- **SkimpyStash** (Debnath, Sengupta and Li) [9]: about 1 byte of RAM per key-value pair, with a hash
  table directory in RAM over a log on flash. A lookup can take several flash reads.
- **SILT** (Lim, Fan, Andersen and Kaminsky) [10]: partial-key cuckoo hashing, which keeps part of each
  key and not the full key. It reports about 0.7 bytes of DRAM per entry.
- **RocksDB's data block hash index** (2018) [11]: inside one data block, it maps the hash of a key to a
  restart point, with no keys. It costs about 1 byte per key, falls back to binary search on a collision,
  and helps only point lookups. It is the same idea as ours, but inside one block, not across blocks.

### 7.4 The hash table layouts in Options 2 and 3

- **Ordered hash tables** (Amble and Knuth) [12] keep the keys in a probe sequence in order, so an
  unsuccessful search can stop early. Option 2 orders entries by home instead of by key, with the same aim.
- **Robin Hood hashing** (Celis, Larson and Munro) [13] keeps the entry that is farther from its home in
  place on a collision. This also sorts each run by home, and gives a similar early stop. Option 2 gets
  that order more simply, by sorting before it inserts, because the table is written once.
- **Unchained hash tables with Bloom filters** (Birler, Schmidt, Fent and Neumann) [14] store each
  bucket's tuples next to each other and put a 16-bit Bloom filter in each directory entry. Option 3
  follows this design, with compact offsets in place of pointers, and a chunk and a tag in place of tuples.

### 7.5 Why a table beats filters for each block

Take a segment with B chunks, and a target of about ε wrong chunk reads per lookup.

- **Filters for each chunk:** each filter must have a false-positive rate of about ε / B, which costs
  about 1.44 × (log2 B + log2 1/ε) bits per key. A lookup must test about B filters. Group and segment
  filters cut the scan but cost more bits: the PR spends about 40 bits per key.
- **A table with no keys:** it stores the chunk number (log2 B bits) and a fingerprint (log2 1/ε bits),
  plus some room for empty slots. A lookup reads one place.

Both pay about log2 B bits per key to say which chunk. The filters pay it 1.44 times over, and they also
scan. This is why the table in Option 1 is both smaller and O(1).

### 7.6 Why the combination is rare, and why it fits `_id`

**Why columnar formats seldom do this:**

1. They are built for scans. Min/max and Bloom filters for each block help many kinds of query. A map from
   key to block helps only exact lookups of an unclustered key with many values, which in practice means a
   primary key. Most systems sort by such a key, or keep a separate index with full keys.
2. Structures for each block compose. They are written while streaming, with bounded memory, and they can
   be appended, split or merged. A global table needs every hash at the end, so it needs a spill to disk,
   and it is rebuilt at every compaction.
3. A hash index answers only exact lookups. Sorted indexes and min/max also serve ranges and prefixes.
4. Data lakes have many files, and a key index across files must be kept up to date in a transaction, as
   Hudi does in a metadata table [4].
5. Systems where point lookups dominate usually keep the keys. Designs with no keys appear where the
   index must be very small and a read of the data happens anyway: the key-value stores in 7.3.

**Why `_id` in a columnar segment is a good fit:**

1. Point lookups by key dominate. Every write with an explicit id does a version lookup, and so does every
   update and every get by id.
2. The keys can be unclustered. With random or client-set ids, min/max is useless and filters for each
   chunk must be scanned.
3. The keys must stay compressed, because saving space is the aim. An inverted index needs its keys in a
   form it can search.
4. The read that checks a hit happens anyway. To find the document, the reader must decode the chunk and
   compare the bytes. A fingerprint is enough, and a false positive costs a read that a true hit also costs.
5. The value is small. A chunk number is about 16 bits, so a slot costs about as much as a Bloom filter
   does for each key.
6. Segments are written once, and a merge rewrites the whole column, so a table built at the end of the
   column adds no new kind of cost. Only the writer's memory needs care.
7. The scope is one segment, so there is no index across files to keep up to date.

### 7.7 References

1. Apache Parquet, "Bloom Filter" (split block Bloom filter specification).
   <https://parquet.apache.org/docs/file-format/bloomfilter>
2. F. Putze, P. Sanders, J. Singler. "Cache-, Hash- and Space-Efficient Bloom Filters". WEA 2007, LNCS 4525,
   pp. 108–121. Journal version: ACM J. Exp. Algorithmics 14 (2009). <https://doi.org/10.1007/978-3-540-72845-0_9>
3. ClickHouse documentation, "Data skipping indexes".
   <https://clickhouse.com/docs/optimize/skipping-indexes>
4. Apache Hudi, release 0.14.0 notes and "Record Level Index" blog post (2023).
   <https://hudi.apache.org/releases/release-0.14.0>, <https://hudi.apache.org/blog/2023/11/01/record-level-index>
5. B. Chazelle, J. Kilian, R. Rubinfeld, A. Tal. "The Bloomier filter: an efficient data structure for
   static support lookup tables". SODA 2004, pp. 30–39. <https://www.cs.princeton.edu/~chazelle/pubs/soda-rev04.pdf>
6. P. C. Dillinger, L. Hübschle-Schneider, P. Sanders, S. Walzer. "Fast Succinct Retrieval and Approximate
   Membership Using Ribbon". SEA 2022, LIPIcs 233. <https://doi.org/10.4230/LIPIcs.SEA.2022.4>
7. B. Fan, D. G. Andersen, M. Kaminsky, M. Mitzenmacher. "Cuckoo Filter: Practically Better Than Bloom".
   CoNEXT 2014, pp. 75–88. <https://doi.org/10.1145/2674005.2674994>
8. P. Pandey, M. A. Bender, R. Johnson, R. Patro. "A General-Purpose Counting Filter: Making Every Bit
   Count". SIGMOD 2017, pp. 775–787. <https://doi.org/10.1145/3035918.3035963>
9. B. Debnath, S. Sengupta, J. Li. "SkimpyStash: RAM Space Skimpy Key-Value Store on Flash-based Storage".
   SIGMOD 2011, pp. 25–36. <https://doi.org/10.1145/1989323.1989327>
10. H. Lim, B. Fan, D. G. Andersen, M. Kaminsky. "SILT: A Memory-Efficient, High-Performance Key-Value
    Store". SOSP 2011. <https://www.pdl.cmu.edu/PDL-FTP/Storage/sosp11_silt.pdf>
11. RocksDB blog, "Improving Point-Lookup Using Data Block Hash Index" (2018).
    <https://rocksdb.org/blog/2018/08/23/data-block-hash-index.html>
12. O. Amble, D. E. Knuth. "Ordered hash tables". The Computer Journal 17(2), 1974, pp. 135–142.
13. P. Celis, P.-Å. Larson, J. I. Munro. "Robin Hood hashing". FOCS 1985, pp. 281–288.
14. A. Birler, T. Schmidt, P. Fent, T. Neumann. "Simple, Efficient, and Robust Hash Tables for Join
    Processing". DaMoN 2024. <https://doi.org/10.1145/3662010.3663442>,
    <https://db.in.tum.de/~birler/papers/hashtable.pdf>

---

## 8. Comparison

| | Option 1: bucketed | Option 2: ordered | Option 3: unchained + filters |
|---|---|---|---|
| Size (30M ids) | 4.14 B/id (12-bit tags, measured) | about 4.12 B/id (8-bit tags) | about 4.2 B/id (8-bit tags) |
| Absent: average reads | 24 slots, 85 B | 4.4 slots, 16 B | 1.2, 3 B |
| Absent: false decodes | 0.55% | 0.42% | 0.10% |
| p99 reads: no duplicates / 20% duplicates | 168 / 236 | 16 / 55 | 6 / 6 |
| Warm-cache latency | measured: about 12.6 µs present, 0.34 µs absent | expected about the same | expected about the same |
| Status | Built, tested, benchmarked | Simulated | Simulated |
| Code | Simplest | Small diff on Option 1 | Most code |

All three replace the PR's scan with an O(1) lookup. That is the big win: 165.5 µs down to about
13 µs at 30M ids. With a warm cache, the three differ little in latency, because one true chunk decode
(about 12 µs) dominates a present lookup. They differ in bytes read, in the worst case, and in
behavior with many duplicates. These matter most when the table is not in the page cache.

### Recommendation

- **For a first proposal, use Option 2.** It is a small, low-risk change to working code. It is the
  same size, reads about 5x fewer bytes, and has a short tail.
- **If update-heavy indices or cold reads matter, use Option 3.** It is the strongest design, but it
  has the most code.
- **Either way**, the main point for the PR is the same: replace the group-filter scan with an O(1)
  lookup.

The latencies in this section come from the library benchmark. Section 9 has the same comparison through
the engine's code path, at 10M ids.

---

## 9. Engine-path results at 10M ids

### What the benchmark does

`ColumnarIdEngineBenchmark` makes the Lucene calls the engine makes for `_id`, with the real `MapperService`
and codec, on an index with `index.mode: columnar`:

- **Load:** each document is parsed with `IndexShard.prepareIndex`.
  - Random ids: a version lookup (`VersionsAndSeqNoResolver.loadDocIdAndVersion`) first, which finds
    nothing, then `addDocuments`.
  - Auto ids: no lookup, as in the engine's append-only path.
  - The lookup reader hides soft-deleted documents and is refreshed every 50k operations.
- **Force merge** to one segment.
- **Measured (JMH):** one version lookup in the merged segment, for a present or an absent id.
- **Updates:** 200k updates of random ids. Each is a version lookup, then `softUpdateDocuments`. The last
  refresh applies the soft deletes.

**Not covered:** the translog, the live version map, replication, and retained soft-deleted documents. It
times the `_id` work of indexing, not all of indexing.

**Three setups, one build:**

| Setup | JVM option |
|---|---|
| TERMS (the inverted index) | `-Des.columnar_id_bloom_filter_feature_flag_enabled=false` |
| FILTERS (the PR) | none |
| TABLE (Option 1, 12-bit tags) | `-Des.columnar_id_hash_tag_bits=12` |

One JMH fork per case, 5 measured iterations. Load and force-merge times come from two forks, which agree
within about 10%. The tables give the mean of the two.

### Random ids (client-set)

| | TERMS | FILTERS (PR) | TABLE (ours) |
|---|---|---|---|
| Version lookup, present (merged) | 1.31 µs | 64.9 µs | **16.2 µs** |
| Version lookup, absent (merged) | 0.086 µs | 1.17 µs | **0.29 µs** |
| 200k updates | 1.46 s | 29.0 s | **9.2 s** |
| …of which engine version lookups | 0.37 s | 13.0 s | 3.4 s |
| Load 10M docs | 41.8 s | 68.4 s | 75.4 s |
| …of which version lookups | 8.9 s | 30.3 s | 37.6 s |
| Force merge | 6.6 s | 26.1 s | 31.3 s |
| `_id` lookup structure | 196.8 MB (terms and Bloom: `.tim`, `.tip`, `.bfi`) | 50.5 MB (kind 4) | **40.0 MB (kind 6)** |
| Whole index | 366.3 MB | 220.3 MB | 209.8 MB |

### Auto ids (four coordinating nodes, interleaved)

FILTERS and TABLE both write intervals here (kind 5, 1.06 MB), so they give the same results.

| | TERMS | FILTERS | TABLE |
|---|---|---|---|
| Version lookup, present / absent | 1.59 / 0.081 µs | 24.3 / 0.68 µs | 24.6 / 0.68 µs |
| 200k updates | 1.74 s | 13.1 s | 13.0 s |
| Load 10M docs (no lookups) | 24.4 s | 17.0 s | 16.9 s |
| Force merge | 8.9 s | 5.6 s | 5.2 s |
| Whole index | 76.4 MB | 11.9 MB | 11.9 MB |

### Against the numbers in the PR description

The PR description gives numbers for 30M docs, one run each, from a harness that is not in the PR.
The table gives each result as FILTERS ÷ TERMS.

| Ratio, FILTERS ÷ TERMS | PR description (30M) | Ours, random ids (10M) | Ours, auto ids (10M) |
|---|---|---|---|
| Present lookup | 68x | 50x | 15x |
| Absent lookup | 5.7x | 13.6x | 8.4x |
| 200k updates | 9.3x | 19.9x | 7.5x |
| Load | 0.73x | 1.64x | 0.70x |
| Force merge | 0.57x | 3.9x | 0.63x |
| Whole index | 0.33x | 0.60x | 0.16x |

- **The PR's load, merge and update rows match our auto ids.** The direction and size are close: load about
  30% faster, merge about 40% faster, updates 7x to 9x slower. With random ids, load and merge go the other
  way, and filters are slower than terms.
- **The PR's lookup rows do not match our auto ids.** Its 137 µs present lookup is far above our 24 µs with
  intervals. One explanation: ids from a single generator ascend, the writer writes no skip region, and a
  lookup does a binary search over chunks. We measured about 90 µs at 1M docs in that case (open question
  5). This is a guess, because the PR does not say how its ids were generated.
- **Ratios are what we can compare.** The hardware, document shape and segment size differ.

### What the table changes (random ids)

| | TABLE against FILTERS | TABLE against TERMS |
|---|---|---|
| Present lookup | 4.0x faster | 12.4x slower |
| Absent lookup | 4.0x faster | 3.4x slower |
| 200k updates | 3.1x faster | 6.3x slower |
| Load | 10% slower | 1.8x slower |
| Force merge | 20% slower | 4.7x slower |
| `_id` lookup structure | 21% smaller | 4.9x smaller |
| Whole index | 5% smaller | 43% smaller |

- **Lookups and updates get much faster than the PR**, and the lookup structure is the smallest of the three.
- **Updates are still about 6x slower than terms.** The PR description calls updates the weak spot. The table
  makes them cheaper, but does not close the gap.
- **Load and merge are 10% to 20% slower than the PR.** Two likely causes, not yet profiled:
  - During load, a lookup visits many small flushed segments. Each has about a 0.5% chance of a false
    positive that decodes a chunk. The PR's filters need three levels to agree first, so they decode less.
  - The table is built on the heap at every flush and merge.
- **With random ids, both the PR and the table are slower than terms at load and merge.** The PR's gain in
  indexing speed holds for auto ids, not for client-set random ids.

### Updates decode each chunk twice (hypothesis)

The update time minus the engine's lookup time is much larger without terms:

| Random ids, 200k updates | Total | Engine lookups | The rest | The rest, above TERMS, per update |
|---|---|---|---|---|
| TERMS | 1.46 s | 0.37 s | 1.09 s | none |
| FILTERS | 29.0 s | 13.0 s | 15.9 s | about 74 µs |
| TABLE | 9.2 s | 3.4 s | 5.9 s | about 24 µs |

The extra cost per update is close to the cost of one more lookup: about 65 µs with filters and about
17 µs with the table. When Lucene applies a soft update at refresh, it finds the old version's `_id` in
every segment, through the same doc-values lookup path. So each update probably decodes a chunk twice.
A profile is needed to confirm this.

If this is right, the table can't remove the second cost, because it is the chunk decode again. The next
targets would then be the chunk decode itself (raw chunks for ids that do not compress, or smaller chunks)
and the work of applying soft updates.

---

## 10. Open questions (all options)

1. **Retained old versions.** The PR skips `PrunePostingsMergePolicy`, so every retained version of
   an id stays findable. An update-heavy index then gets more candidate chunks for each lookup. A fix
   is to leave deleted documents out of the table at merge time, while keeping their values in the
   doc values. The writer would need the soft-delete state. This is not benchmarked yet.
2. **Writer memory.** The prototype holds every (hash, chunk) pair on the heap: about 12 bytes per
   entry, plus the slots during the build. Production needs a spill to disk, partitioned by hash prefix.
3. **Format version.** In the prototype, kind 6 rides on `VERSION_MEMBERSHIP_SEGMENT_FILTER`. It needs
   its own version.
4. **Ids that ascend.** Auto ids from a single generator ascend in byte order. The writer then writes
   no skip region, and a lookup took about 90 µs at 1M docs. This is not profiled. It may be a problem
   in the PR itself.
5. **Benchmark scope.** The library benchmark measures lookups in one merged segment. The engine-path
   benchmark (section 9) adds the engine's lookup code, loads and updates, but not the translog, the live
   version map, replication, or retained history. Neither one is an HTTP or cluster benchmark.
6. **The second chunk decode on update.** Section 9 suggests that applying a soft update decodes the
   chunk again. A profile of a TABLE update run would confirm this.
7. **Load and merge with random ids.** Both the PR and the table are slower than terms here, and the
   table is 10% to 20% slower than the PR. Profile where the time goes.
8. **The ids in the PR's numbers.** Its load, merge and update ratios match our auto ids, but its lookup
   times do not. The PR does not say how its ids were generated.

---

## 11. How to reproduce

Prototype (Option 1), on branch `parker/columnar-id-hash-index`:

```
./gradlew :libs:columnar:test --tests "org.elasticsearch.columnar.string.HashSkipTests"
./gradlew :benchmarks:run --args="ColumnarIdLookupBenchmark.versionLookup -p numDocs=10000000,30000000 -p ids=RANDOM_ID"
./gradlew :benchmarks:run --args="ColumnarIdLookupBenchmark.seekExact -p numDocs=30000000 -p ids=RANDOM_ID -p layout=FILTERS,HASH_TABLE_12 -p probe=PRESENT"
```

The switch and the server test, with and without the table:

```
./gradlew :server:test --tests "org.elasticsearch.index.codec.columnar.ColumnarIdHashTableTests"
./gradlew :server:test --tests "org.elasticsearch.index.codec.columnar.ColumnarIdHashTableTests" \
    -Dtests.jvm.argline="-Des.columnar_id_hash_tag_bits=12"
```

Engine-path benchmark (section 9), one invocation per setup:

```
./gradlew :benchmarks:run --args="ColumnarIdEngineBenchmark -p numDocs=10000000 -p setup=TERMS \
    -jvmArgsAppend -Des.columnar_id_bloom_filter_feature_flag_enabled=false"
./gradlew :benchmarks:run --args="ColumnarIdEngineBenchmark -p numDocs=10000000 -p setup=FILTERS"
./gradlew :benchmarks:run --args="ColumnarIdEngineBenchmark -p numDocs=10000000 -p setup=TABLE \
    -jvmArgsAppend -Des.columnar_id_hash_tag_bits=12"
```

The simulation scripts and the raw results are kept outside the repository, because results are not
committed here (see `libs/columnar/AGENTS.md`). The numbers in this document come from them. They are:

- Python simulations of all the designs: Options 1 to 3, idea A, flat tables, bucket sizes, and the
  overflow bit. They use random hashes, 400k entries, and one seed.
- The JMH JSON output of `ColumnarIdLookupBenchmark` (random and auto ids, 10M and 30M, `versionLookup`
  and `seekExact`) and of `ColumnarIdEngineBenchmark` (10M, all three setups), with the setup lines that
  give the load, merge and update times and the bytes of each kind of file.
