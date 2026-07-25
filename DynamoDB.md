# Amazon DynamoDB — Wiki / Quick Checklist

> Examples use `awslocal` (LocalStack). Swap `awslocal` → `aws` for real AWS; every flag is identical.
> Running example: a `Users` table (simple key) and an `Orders` table (composite key).

## Contents
- [Mental model](#mental-model)
- [How data is physically stored](#how-data-is-physically-stored)
- [Partition key](#partition-key)
- [Sort key](#sort-key)
- [Sorting traps](#sorting-traps)
- [Query vs Scan](#query-vs-scan)
- [Secondary indexes: LSI vs GSI](#secondary-indexes-lsi-vs-gsi)
- [Create tables](#create-tables)
- [Table discovery](#table-discovery)
- [Write items](#write-items)
- [Read items](#read-items)
- [Update items](#update-items)
- [Delete items](#delete-items)
- [Conditional writes](#conditional-writes)
- [Batch operations](#batch-operations)
- [Transactions](#transactions)
- [Index operations](#index-operations)
- [Capacity & throughput](#capacity--throughput)
- [TTL](#ttl)
- [Streams](#streams)
- [Single-table design](#single-table-design)
- [Type reference](#type-reference)
- [Limits](#limits)
- [Troubleshooting checklist](#troubleshooting-checklist)

## Mental Model

DynamoDB is **not** a database you query flexibly. It is a distributed hash map whose
values happen to be sorted lists. Everything good and everything painful follows from
that one sentence.

```
   Your key            Storage                      What you can ask
   ────────            ───────                      ────────────────
   PartitionKey  ──►   which machine?          ──►  must be EXACT, always
                       (hash function)              no ranges, no wildcards

   SortKey       ──►   where in the list?      ──►  ranges, prefixes, ordering
                       (sorted B-tree)              =, <, >, BETWEEN, begins_with
```

Three rules that follow:
1. **You must know the partition key to read efficiently.** No exceptions. Not knowing
   it means a Scan, which reads the entire table.
2. **You design the table around your queries**, not around your entities. Relational
   modelling first, then querying, is exactly backwards here.
3. **New access pattern = new index (or new table).** You cannot bolt on a `WHERE` clause
   the way you can in SQL.

## How Data Is Physically Stored

### Step 1 — the partition key is hashed

DynamoDB runs the partition key value through an internal hash function. The result
picks a physical partition (roughly, a machine + SSD).

```
   put-item { userId: "U#42", ... }
                    │
                    ▼
            hash("U#42") = 0x8f3a…
                    │
   ┌────────────────┼────────────────┬────────────────┐
   ▼                ▼                ▼                ▼
┌────────┐      ┌────────┐      ┌────────┐      ┌────────┐
│ Part 1 │      │ Part 2 │      │ Part 3 │      │ Part 4 │
│ ~10 GB │      │ ~10 GB │      │ ~10 GB │      │ ~10 GB │
│3000 RCU│      │3000 RCU│      │3000 RCU│      │3000 RCU│
│1000 WCU│      │1000 WCU│      │1000 WCU│      │1000 WCU│
└────────┘      └────────┘      └────────┘      └────────┘
                     ▲
                 lands here
```

The hash is deliberately scrambling: `U#41` and `U#42` almost certainly land on
different partitions. **Adjacent partition key values are not stored near each other.**
This is why you cannot range-scan a partition key.

### Step 2 — within a partition, items sort by sort key

All items sharing a partition key form an **item collection**, physically contiguous and
kept sorted by sort key:

```
Partition holding customerId = "CUST#55"

┌─────────────┬──────────────────┬─────────┬──────────┐
│ customerId  │ orderDate  (SK)  │ total   │ status   │
├─────────────┼──────────────────┼─────────┼──────────┤
│ CUST#55     │ 2026-01-04       │  4999   │ SHIPPED  │  ▲
│ CUST#55     │ 2026-03-11       │  1250   │ SHIPPED  │  │ sorted
│ CUST#55     │ 2026-07-25       │  8900   │ PENDING  │  │ ascending
│ CUST#55     │ 2026-09-02       │   300   │ PENDING  │  ▼
└─────────────┴──────────────────┴─────────┴──────────┘
        ▲                ▲
        │                └── ordered, so ranges are cheap
        └── exact match only, because it was hashed
```

Reading `CUST#55`'s orders in a date range is a **contiguous disk read on one machine**.
That is why Query is fast and Scan is not.

### Step 3 — the two key types side by side

```
SIMPLE KEY (partition key only)          COMPOSITE KEY (partition + sort)
one item per key value                   many items per partition key value

  U#41 ──► { name: "Ada"  }               CUST#55 ──► ┌ 2026-01-04 ─┐
  U#42 ──► { name: "Alan" }                           │ 2026-03-11 │
  U#43 ──► { name: "Grace"}                           │ 2026-07-25 │
                                                      └ 2026-09-02 ┘
  get-item only                           CUST#88 ──► ┌ 2026-02-19 ─┐
  no ranges possible                                  └ 2026-06-30 ┘

                                          get-item AND query (ranges)
```

## Partition Key

Also called the **hash key** or **HASH** key in the CLI. Mandatory on every table.

**What it does:** decides which physical partition stores the item.
**What it costs you:** you can only ever match it with `=`. Never `<`, never
`begins_with`, never a wildcard.

### Choosing one

The goal is **high cardinality and even access**. A partition key with few distinct
values, or one where a handful of values get all the traffic, creates a hot partition:

```
BAD — status as partition key (3 distinct values)

  hash("PENDING")   ──► Partition 1   ████████████████████  90% of traffic
  hash("SHIPPED")   ──► Partition 2   ██                     8%
  hash("CANCELLED") ──► Partition 3   █                      2%
                                      ▲
                        throttled at 3000 RCU / 1000 WCU
                        while the rest of the table idles


GOOD — customerId as partition key (millions of distinct values)

  hash("CUST#55")   ──► Partition 1   ███
  hash("CUST#88")   ──► Partition 2   ███
  hash("CUST#12")   ──► Partition 3   ███
  …                                   ███   spread evenly
```

Checklist for a partition key:
- [ ] Many distinct values (millions, not dozens)
- [ ] Traffic spread roughly evenly across them
- [ ] Known exactly at read time — you must be able to supply it
- [ ] Not monotonically shared by all writers (e.g. today's date as PK = one hot partition)

**Write sharding** — when you genuinely must group by something low-cardinality, append
a random suffix to spread the writes and fan out on read:

```
PK = "2026-07-25#0"   ┐
PK = "2026-07-25#1"   │  10 shards → 10 partitions → 10× throughput
PK = "2026-07-25#2"   │  reads must query all 10 and merge
…                     ┘
PK = "2026-07-25#9"
```

## Sort Key

Also called the **range key** or **RANGE** in the CLI. Optional.

**What it does:** orders items inside one partition, and unlocks range queries.
**What it gives you:** `=`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `begins_with`.
**What it does not give you:** `contains`, `ends_with`, `LIKE '%x%'` — those require a
Scan or a differently-keyed index. Sorted storage can seek to a prefix, never a suffix.

```
Query: customerId = "CUST#55" AND orderDate BETWEEN "2026-02-01" AND "2026-08-01"

┌─────────────┬──────────────────┐
│ CUST#55     │ 2026-01-04       │   skipped — seek straight past it
├─────────────┼──────────────────┤
│ CUST#55     │ 2026-03-11       │ ◄─┐
│ CUST#55     │ 2026-07-25       │ ◄─┤ contiguous read, only these billed
├─────────────┼──────────────────┤   │
│ CUST#55     │ 2026-09-02       │   │ stop — past the range
└─────────────┴──────────────────┘ ──┘
```

### The composite sort key pattern

Because `begins_with` works on prefixes, encoding a hierarchy into the sort key gives
you multiple query granularities from one index:

```
SK = "ORDER#2026-07-25#1001"

begins_with(SK, "ORDER#")               → all orders
begins_with(SK, "ORDER#2026-07")        → July's orders
begins_with(SK, "ORDER#2026-07-25")     → that day's orders
SK = "ORDER#2026-07-25#1001"            → exactly one
```

Order matters: put the coarsest component leftmost. `"1001#2026-07-25"` gives you none
of the above, because the prefix no longer aligns with how you filter.

## Sorting Traps

### Strings sort lexicographically, not numerically

The single most common DynamoDB modelling bug:

```
Sort key type S (string), values "1".."20"

stored order:  "1", "10", "11", "2", "20", "3", "4"
                     ▲          ▲
                     └──────────┴── "10" before "2", because '1' < '2'

Fix — zero-pad to a fixed width:
stored order:  "001", "002", "003", "004", "010", "011", "020"  ✅
```

Same trap with dates. `"7/25/2026"` sorts uselessly; **ISO-8601 (`2026-07-25`) sorts
correctly as a plain string** because its components are already most-significant-first
and fixed-width. Always use ISO-8601 for date sort keys.

Number type (`N`) sorts numerically and needs no padding — but you cannot then build
composite prefixes with it, since composites must be strings.

### Descending order

Items are stored ascending. To read newest-first, reverse the scan direction — do **not**
sort in your application, that reads the whole collection:

```bash
awslocal dynamodb query \
  --table-name Orders \
  --key-condition-expression "customerId = :c" \
  --expression-attribute-values '{":c":{"S":"CUST#55"}}' \
  --no-scan-index-forward \
  --max-items 1
```
`--no-scan-index-forward` + `--max-items 1` = "most recent order", one item read.

## Query vs Scan

The difference is not a performance detail. It is the whole product.

```
QUERY — you supply the partition key                SCAN — you supply nothing
                                                     
    ┌────────┐  ┌────────┐  ┌────────┐              ┌────────┐  ┌────────┐  ┌────────┐
    │ Part 1 │  │ Part 2 │  │ Part 3 │              │ Part 1 │  │ Part 2 │  │ Part 3 │
    │  ████  │  │        │  │        │              │ ██████ │  │ ██████ │  │ ██████ │
    └────────┘  └────────┘  └────────┘              └────────┘  └────────┘  └────────┘
         ▲                                               ▲           ▲           ▲
    one machine, contiguous read                    every item, every partition
    cost ∝ items returned                           cost ∝ TABLE SIZE
```

| | Query | Scan |
|---|---|---|
| Requires | Partition key `=` | Nothing |
| Reads | Only matching item collection | Every item in the table |
| Cost grows with | Result size | Table size |
| Sort key conditions | Yes | No |
| Acceptable in production | Yes | Almost never on a large table |

### Filter expressions do not save you money

This surprises everybody. A filter is applied **after** items are read and **after** you
are billed:

```
scan/query reads 10,000 items  ──►  billed for 10,000
        │
        ▼
   FilterExpression: status = "PENDING"
        │
        ▼
   returns 12 items            ──►  still billed for 10,000
```

A filter reduces network bytes, never read capacity. If you find yourself filtering
heavily, you need a different key or an index — that is the actual fix.

## Secondary Indexes: LSI vs GSI

An index is a **separate, automatically maintained copy** of your data under a different
key. It is not a pointer structure like a relational index.

```
BASE TABLE                          GSI "status-index"
PK=customerId  SK=orderDate         PK=status  SK=orderDate

CUST#55 │ 2026-01-04 │ SHIPPED      PENDING   │ 2026-07-25 │ CUST#55
CUST#55 │ 2026-07-25 │ PENDING      PENDING   │ 2026-09-02 │ CUST#55
CUST#55 │ 2026-09-02 │ PENDING      SHIPPED   │ 2026-01-04 │ CUST#55
CUST#88 │ 2026-02-19 │ SHIPPED      SHIPPED   │ 2026-02-19 │ CUST#88

"orders for one customer"           "all pending orders, any customer"
```

Same data, re-sorted under a different key, so a second access pattern becomes a Query
instead of a Scan.

| | LSI (Local) | GSI (Global) |
|---|---|---|
| Partition key | **Same** as table | **Any** attribute |
| Sort key | Different | Any |
| Created | **Table creation only** — never after | Any time, on a live table |
| Deleted | Only by deleting the table | Any time |
| Consistency | Strong reads available | **Eventually consistent only** |
| Capacity | Shares the table's | Its own |
| Limit per table | 5 | 20 |
| Constraint | Item collection capped at **10 GB** | None |

### Which to reach for

**Default to GSI.** LSIs carry two serious drawbacks: they are permanent (creation-time
only, undeletable) and they impose a 10 GB ceiling on any single item collection — a
limit that does not exist otherwise and that you hit at the worst possible time.

Reach for an LSI only when you need a **strongly consistent** read on an alternate sort
key within the same partition. That is the one thing a GSI cannot do.

### Projections — what gets copied into the index

```
KEYS_ONLY   │ table keys + index keys        │ smallest, cheapest
INCLUDE     │ keys + attributes you name     │ usually the right answer
ALL         │ every attribute                │ largest, most expensive
```

An attribute not projected is **not retrievable from the index**. Querying the index and
then fetching the full item from the base table costs a second read per item, so if you
are doing that consistently, project the attributes you need.

## Create Tables

### Create a table with a simple key (partition key only)
One item per key value. `get-item` only — no ranges are possible.
**Use when:** a pure key-value lookup — user profiles, sessions, feature flags, config.
```bash
awslocal dynamodb create-table \
  --table-name Users \
  --attribute-definitions AttributeName=userId,AttributeType=S \
  --key-schema AttributeName=userId,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST
```

### Create a table with a composite key (partition + sort)
Many items per partition key, sorted and range-queryable.
**Use when:** one-to-many relationships — a customer's orders, a device's readings, a
chat's messages. This is the shape you want most of the time.
```bash
awslocal dynamodb create-table \
  --table-name Orders \
  --attribute-definitions \
      AttributeName=customerId,AttributeType=S \
      AttributeName=orderDate,AttributeType=S \
  --key-schema \
      AttributeName=customerId,KeyType=HASH \
      AttributeName=orderDate,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST
```
`--attribute-definitions` declares only **key** attributes. Everything else is schemaless
and needs no declaration — a frequent point of confusion.

### Create a table with a GSI at creation time
Cheaper than adding one later, since backfilling an index on a live table takes time and
capacity.
**Use when:** you already know the second access pattern.
```bash
awslocal dynamodb create-table \
  --table-name Orders \
  --attribute-definitions \
      AttributeName=customerId,AttributeType=S \
      AttributeName=orderDate,AttributeType=S \
      AttributeName=status,AttributeType=S \
  --key-schema \
      AttributeName=customerId,KeyType=HASH \
      AttributeName=orderDate,KeyType=RANGE \
  --global-secondary-indexes '[{
      "IndexName":"status-index",
      "KeySchema":[
        {"AttributeName":"status","KeyType":"HASH"},
        {"AttributeName":"orderDate","KeyType":"RANGE"}],
      "Projection":{"ProjectionType":"ALL"}
    }]' \
  --billing-mode PAY_PER_REQUEST
```

### Create a table with an LSI
**Must** be done at creation. There is no `update-table` path to add one later, ever.
**Use when:** you need strongly consistent reads on an alternate sort key. Otherwise
prefer a GSI.
```bash
awslocal dynamodb create-table \
  --table-name Orders \
  --attribute-definitions \
      AttributeName=customerId,AttributeType=S \
      AttributeName=orderDate,AttributeType=S \
      AttributeName=total,AttributeType=N \
  --key-schema \
      AttributeName=customerId,KeyType=HASH \
      AttributeName=orderDate,KeyType=RANGE \
  --local-secondary-indexes '[{
      "IndexName":"total-index",
      "KeySchema":[
        {"AttributeName":"customerId","KeyType":"HASH"},
        {"AttributeName":"total","KeyType":"RANGE"}],
      "Projection":{"ProjectionType":"KEYS_ONLY"}
    }]' \
  --billing-mode PAY_PER_REQUEST
```

### Create a provisioned-capacity table
Fixed RCU/WCU instead of pay-per-request.
**Use when:** steady, predictable traffic — roughly 6–7× cheaper than on-demand at high
sustained utilisation. Wrong choice for spiky or unknown load.
```bash
awslocal dynamodb create-table \
  --table-name Orders \
  --attribute-definitions AttributeName=customerId,AttributeType=S \
  --key-schema AttributeName=customerId,KeyType=HASH \
  --provisioned-throughput ReadCapacityUnits=10,WriteCapacityUnits=5
```

### Wait for a table to become ACTIVE
Table creation is asynchronous; writing too early fails.
**Use when:** in any provisioning script, between create and first write.
```bash
awslocal dynamodb wait table-exists --table-name Orders
```

## Table Discovery

### List all tables
Confirms what exists in this region/endpoint.
**Use when:** starting work; after a create that seemingly did nothing (usually the
wrong region or endpoint).
```bash
awslocal dynamodb list-tables
```

### Describe a table
Key schema, indexes, item count, size, status, capacity mode — everything in one call.
**Use when:** first look at an unfamiliar table; checking whether a GSI finished
backfilling (`IndexStatus`).
```bash
awslocal dynamodb describe-table --table-name Orders
```

### Show just the key schema
Cuts the noise when all you need is "what are the keys?".
**Use when:** writing a query and you need the exact attribute names.
```bash
awslocal dynamodb describe-table --table-name Orders \
  --query 'Table.{Keys:KeySchema,Attrs:AttributeDefinitions,GSIs:GlobalSecondaryIndexes[].IndexName}'
```

### Check item count and size
Both are updated roughly every 6 hours — treat as an estimate, not a count.
**Use when:** capacity planning, or sanity-checking a bulk load.
```bash
awslocal dynamodb describe-table --table-name Orders \
  --query 'Table.{Items:ItemCount,Bytes:TableSizeBytes}'
```

## Write Items

### Put an item
Creates the item, or **completely replaces** it if the key already exists. Attributes
present on the old item and absent from the new one are silently lost.
**Use when:** you have the whole item and replacement is intended. If not, use
`update-item`.
```bash
awslocal dynamodb put-item \
  --table-name Orders \
  --item '{
    "customerId": {"S":"CUST#55"},
    "orderDate":  {"S":"2026-07-25"},
    "total":      {"N":"4999"},
    "status":     {"S":"PENDING"},
    "items":      {"L":[{"S":"SKU-1"},{"S":"SKU-2"}]},
    "shipped":    {"BOOL":false}
  }'
```

### Put an item from a file
Escaping large JSON inline is miserable in any shell.
**Use when:** items with nested structures, or seeding fixtures.
```bash
awslocal dynamodb put-item --table-name Orders --item file://order.json
```

### Put and get the old values back
`ALL_OLD` returns what the item looked like before the overwrite.
**Use when:** you need an audit trail, or want to detect that you clobbered something.
```bash
awslocal dynamodb put-item \
  --table-name Orders \
  --item '{"customerId":{"S":"CUST#55"},"orderDate":{"S":"2026-07-25"},"total":{"N":"5999"}}' \
  --return-values ALL_OLD
```

### See what a write cost
Returns the consumed capacity units.
**Use when:** tuning, or working out why the bill looks the way it does.
```bash
awslocal dynamodb put-item \
  --table-name Orders \
  --item '{"customerId":{"S":"CUST#55"},"orderDate":{"S":"2026-07-25"}}' \
  --return-consumed-capacity TOTAL
```

## Read Items

### Get a single item by key
The cheapest and fastest read DynamoDB offers. Requires the **full** key — partition key,
plus sort key if the table has one.
**Use when:** you know exactly which item you want. Always prefer this.
```bash
awslocal dynamodb get-item \
  --table-name Orders \
  --key '{"customerId":{"S":"CUST#55"},"orderDate":{"S":"2026-07-25"}}'
```

### Get an item with a strongly consistent read
Default reads are eventually consistent and may return a stale copy for a few hundred
milliseconds after a write. This forces the current value at 2× the cost.
**Use when:** read-after-write matters — checking a balance, reading back a just-written
record. Not available on a GSI.
```bash
awslocal dynamodb get-item \
  --table-name Orders \
  --key '{"customerId":{"S":"CUST#55"},"orderDate":{"S":"2026-07-25"}}' \
  --consistent-read
```

### Get only certain attributes
Returns a subset. Note this saves bandwidth, not capacity — the whole item is still read.
**Use when:** items are large and you need two fields. Use `#` aliases for reserved words.
```bash
awslocal dynamodb get-item \
  --table-name Orders \
  --key '{"customerId":{"S":"CUST#55"},"orderDate":{"S":"2026-07-25"}}' \
  --projection-expression "total, #s" \
  --expression-attribute-names '{"#s":"status"}'
```

### Query all items for one partition key
Reads one item collection. The workhorse read.
**Use when:** "all orders for this customer", "all messages in this chat".
```bash
awslocal dynamodb query \
  --table-name Orders \
  --key-condition-expression "customerId = :c" \
  --expression-attribute-values '{":c":{"S":"CUST#55"}}'
```

### Query a sort key range
Contiguous seek + read. Cost is proportional to what comes back, not to table size.
**Use when:** time windows, pagination by key, "orders in Q3".
```bash
awslocal dynamodb query \
  --table-name Orders \
  --key-condition-expression "customerId = :c AND orderDate BETWEEN :from AND :to" \
  --expression-attribute-values '{
    ":c":   {"S":"CUST#55"},
    ":from":{"S":"2026-01-01"},
    ":to":  {"S":"2026-06-30"}
  }'
```

### Query with begins_with on the sort key
Prefix matching — the mechanism behind hierarchical sort keys.
**Use when:** the sort key encodes a hierarchy (`ORDER#2026-07#1001`). Only prefixes
work; there is no `ends_with`.
```bash
awslocal dynamodb query \
  --table-name Orders \
  --key-condition-expression "customerId = :c AND begins_with(orderDate, :prefix)" \
  --expression-attribute-values '{":c":{"S":"CUST#55"},":prefix":{"S":"2026-07"}}'
```

### Query newest-first, limited
Reverses the read direction and stops after N items.
**Use when:** "latest order", "last 20 events". Vastly cheaper than reading everything
and sorting in the application.
```bash
awslocal dynamodb query \
  --table-name Orders \
  --key-condition-expression "customerId = :c" \
  --expression-attribute-values '{":c":{"S":"CUST#55"}}' \
  --no-scan-index-forward \
  --max-items 20
```

### Query a GSI
Same syntax, plus `--index-name`. Eventually consistent — `--consistent-read` is rejected.
**Use when:** the access pattern does not start from the table's partition key.
```bash
awslocal dynamodb query \
  --table-name Orders \
  --index-name status-index \
  --key-condition-expression "#s = :s" \
  --expression-attribute-names '{"#s":"status"}' \
  --expression-attribute-values '{":s":{"S":"PENDING"}}'
```

### Query with a filter
The filter runs **after** the read and after billing. It only shrinks the response.
**Use when:** discarding a small tail of an already-narrow result. Never as a substitute
for a key.
```bash
awslocal dynamodb query \
  --table-name Orders \
  --key-condition-expression "customerId = :c" \
  --filter-expression "total > :min" \
  --expression-attribute-values '{":c":{"S":"CUST#55"},":min":{"N":"1000"}}'
```

### Scan a table
Reads every item in the table. Cost scales with table size, not result size.
**Use when:** tiny tables, one-off migrations, offline exports. Treat its appearance in
a request path as a modelling bug.
```bash
awslocal dynamodb scan --table-name Orders
```

### Parallel scan
Splits a scan into N independent segments for throughput.
**Use when:** a legitimate full-table pass (migration, re-index) that you need finished
quickly. Will consume a lot of capacity — throttle it if the table serves live traffic.
```bash
awslocal dynamodb scan --table-name Orders --total-segments 4 --segment 0 &
awslocal dynamodb scan --table-name Orders --total-segments 4 --segment 1 &
awslocal dynamodb scan --table-name Orders --total-segments 4 --segment 2 &
awslocal dynamodb scan --table-name Orders --total-segments 4 --segment 3 &
wait
```

### Paginate manually
Every Query and Scan caps a page at **1 MB**. A `LastEvaluatedKey` in the response means
there is more — an absent one means you are done.
**Use when:** writing a client by hand. The AWS CLI's `--max-items` paginates for you;
SDKs generally do not.
```bash
awslocal dynamodb query \
  --table-name Orders \
  --key-condition-expression "customerId = :c" \
  --expression-attribute-values '{":c":{"S":"CUST#55"}}' \
  --exclusive-start-key '{"customerId":{"S":"CUST#55"},"orderDate":{"S":"2026-03-11"}}'
```

## Update Items

### Set attributes (upsert)
Modifies named attributes and leaves the rest alone. Creates the item if absent.
**Use when:** almost every mutation. Safer than `put-item`, which replaces wholesale.
```bash
awslocal dynamodb update-item \
  --table-name Orders \
  --key '{"customerId":{"S":"CUST#55"},"orderDate":{"S":"2026-07-25"}}' \
  --update-expression "SET #s = :s, updatedAt = :now" \
  --expression-attribute-names '{"#s":"status"}' \
  --expression-attribute-values '{":s":{"S":"SHIPPED"},":now":{"S":"2026-07-25T10:00:00Z"}}'
```
`status` is a **reserved word** — hence the `#s` alias. So are `name`, `size`, `count`,
`timestamp`, `year`, `data`, and around 570 others. Aliasing everything is a reasonable
habit.

### Atomic counter
`ADD` on a number is applied server-side, so concurrent increments cannot lose updates.
**Use when:** view counts, retry counters, stock levels — anywhere read-modify-write
would race.
```bash
awslocal dynamodb update-item \
  --table-name Orders \
  --key '{"customerId":{"S":"CUST#55"},"orderDate":{"S":"2026-07-25"}}' \
  --update-expression "ADD viewCount :inc" \
  --expression-attribute-values '{":inc":{"N":"1"}}'
```

### Remove attributes
Deletes attributes from the item without touching the item itself.
**Use when:** clearing optional fields, dropping a deprecated attribute. Removing an
attribute that a sparse GSI keys on also removes the item from that index.
```bash
awslocal dynamodb update-item \
  --table-name Orders \
  --key '{"customerId":{"S":"CUST#55"},"orderDate":{"S":"2026-07-25"}}' \
  --update-expression "REMOVE promoCode, tempFlag"
```

### Append to a list
`list_append` concatenates; `if_not_exists` seeds an empty list when the attribute is
missing, which is what makes this safe on a first write.
**Use when:** event logs, tags, line items on an order.
```bash
awslocal dynamodb update-item \
  --table-name Orders \
  --key '{"customerId":{"S":"CUST#55"},"orderDate":{"S":"2026-07-25"}}' \
  --update-expression "SET items = list_append(if_not_exists(items, :empty), :new)" \
  --expression-attribute-values '{":empty":{"L":[]},":new":{"L":[{"S":"SKU-3"}]}}'
```

### Add to a set
Sets deduplicate automatically and are unordered. Distinct from lists (`L`).
**Use when:** tags, permissions, category membership.
```bash
awslocal dynamodb update-item \
  --table-name Orders \
  --key '{"customerId":{"S":"CUST#55"},"orderDate":{"S":"2026-07-25"}}' \
  --update-expression "ADD tags :t" \
  --expression-attribute-values '{":t":{"SS":["priority","gift"]}}'
```

### Update a nested attribute
Dotted paths reach into maps; `[0]` indexes lists.
**Use when:** patching one field of an embedded object without rewriting the whole item.
```bash
awslocal dynamodb update-item \
  --table-name Orders \
  --key '{"customerId":{"S":"CUST#55"},"orderDate":{"S":"2026-07-25"}}' \
  --update-expression "SET address.city = :c" \
  --expression-attribute-values '{":c":{"S":"Tokyo"}}'
```

### Return the updated item
Avoids a follow-up `get-item`, saving a round trip and a read unit.
**Use when:** the caller needs the post-update state. `ALL_NEW`, `ALL_OLD`,
`UPDATED_NEW`, `UPDATED_OLD` and `NONE` are the options.
```bash
awslocal dynamodb update-item \
  --table-name Orders \
  --key '{"customerId":{"S":"CUST#55"},"orderDate":{"S":"2026-07-25"}}' \
  --update-expression "ADD viewCount :inc" \
  --expression-attribute-values '{":inc":{"N":"1"}}' \
  --return-values ALL_NEW
```

## Delete Items

### Delete an item
Requires the full key. Deleting a non-existent item succeeds silently.
**Use when:** ordinary removal.
```bash
awslocal dynamodb delete-item \
  --table-name Orders \
  --key '{"customerId":{"S":"CUST#55"},"orderDate":{"S":"2026-07-25"}}'
```

### Delete and return the old item
Read and remove in one operation.
**Use when:** moving an item elsewhere, or logging what was removed.
```bash
awslocal dynamodb delete-item \
  --table-name Orders \
  --key '{"customerId":{"S":"CUST#55"},"orderDate":{"S":"2026-07-25"}}' \
  --return-values ALL_OLD
```

> **Destructive.** The next two commands cannot be undone. Confirm the table name first.

### Delete a table
Removes the table, its data, and all its indexes.
**Use when:** decommissioning, or resetting a dev environment.
```bash
awslocal dynamodb delete-table --table-name Orders
```

### Empty a table
There is no `TRUNCATE`. Deleting and recreating the table is faster and cheaper than
deleting items one by one — a scan-and-delete pass costs a read *and* a write per item.
**Use when:** clearing test data.
```bash
awslocal dynamodb delete-table --table-name Orders
awslocal dynamodb wait table-not-exists --table-name Orders
# then re-run your create-table
```

## Conditional Writes

Conditions are evaluated **atomically, server-side**. This is DynamoDB's entire
concurrency-control story — there are no row locks and no transactions in the SQL sense.
A failed condition returns `ConditionalCheckFailedException` and changes nothing.

### Insert only if absent
Turns an upsert into a true insert.
**Use when:** enforcing uniqueness, preventing accidental overwrite, idempotent creates.
```bash
awslocal dynamodb put-item \
  --table-name Orders \
  --item '{"customerId":{"S":"CUST#55"},"orderDate":{"S":"2026-07-25"},"total":{"N":"4999"}}' \
  --condition-expression "attribute_not_exists(customerId)"
```
Checking the partition key is the idiom for "this item must not exist" — DynamoDB
evaluates the condition against the whole item identified by the key.

### Optimistic locking (version check)
Write succeeds only if nobody else changed the item since you read it.
**Use when:** read-modify-write on data that concurrent writers touch. On failure, re-read
and retry.
```bash
awslocal dynamodb update-item \
  --table-name Orders \
  --key '{"customerId":{"S":"CUST#55"},"orderDate":{"S":"2026-07-25"}}' \
  --update-expression "SET #s = :new, version = :nextV" \
  --condition-expression "version = :expectedV" \
  --expression-attribute-names '{"#s":"status"}' \
  --expression-attribute-values '{
    ":new":{"S":"SHIPPED"},":nextV":{"N":"8"},":expectedV":{"N":"7"}
  }'
```

### Conditional state transition
Blocks illegal moves in a state machine at the database, not in application code.
**Use when:** only a `PENDING` order may be cancelled; only an `ACTIVE` user may be
suspended.
```bash
awslocal dynamodb update-item \
  --table-name Orders \
  --key '{"customerId":{"S":"CUST#55"},"orderDate":{"S":"2026-07-25"}}' \
  --update-expression "SET #s = :cancelled" \
  --condition-expression "#s = :pending" \
  --expression-attribute-names '{"#s":"status"}' \
  --expression-attribute-values '{":cancelled":{"S":"CANCELLED"},":pending":{"S":"PENDING"}}'
```

### Conditional delete
Refuses to delete unless the guard holds.
**Use when:** never delete a shipped order; never delete a non-empty container.
```bash
awslocal dynamodb delete-item \
  --table-name Orders \
  --key '{"customerId":{"S":"CUST#55"},"orderDate":{"S":"2026-07-25"}}' \
  --condition-expression "#s <> :shipped" \
  --expression-attribute-names '{"#s":"status"}' \
  --expression-attribute-values '{":shipped":{"S":"SHIPPED"}}'
```

## Batch Operations

Batches are **not** transactional. Individual entries can fail while others succeed —
always inspect `UnprocessedItems` / `UnprocessedKeys` and retry them with exponential
backoff. An empty map means everything landed.

### Batch write (put and delete)
Up to **25 items** or 16 MB per call. Roughly 25× fewer round trips than looping.
**Use when:** bulk loads, fan-out writes, seeding. Cannot do conditional writes or
updates — puts and deletes only.
```bash
awslocal dynamodb batch-write-item --request-items '{
  "Orders": [
    {"PutItem":{"Item":{"customerId":{"S":"CUST#55"},"orderDate":{"S":"2026-08-01"},"total":{"N":"100"}}}},
    {"PutItem":{"Item":{"customerId":{"S":"CUST#88"},"orderDate":{"S":"2026-08-02"},"total":{"N":"250"}}}},
    {"DeleteRequest":{"Key":{"customerId":{"S":"CUST#55"},"orderDate":{"S":"2026-01-04"}}}}
  ]
}'
```

### Batch get
Up to **100 items** or 16 MB, across multiple tables in one call.
**Use when:** hydrating a list of known keys — a fan-out read after a GSI query returned
`KEYS_ONLY`.
```bash
awslocal dynamodb batch-get-item --request-items '{
  "Orders": {
    "Keys": [
      {"customerId":{"S":"CUST#55"},"orderDate":{"S":"2026-07-25"}},
      {"customerId":{"S":"CUST#88"},"orderDate":{"S":"2026-02-19"}}
    ],
    "ProjectionExpression": "customerId, orderDate, total"
  }
}'
```

### Batch write from a file
Inline JSON at this size is unmanageable in a shell.
**Use when:** seeding fixtures, migrations.
```bash
awslocal dynamodb batch-write-item --request-items file://seed.json
```

## Transactions

All-or-nothing across up to **100 items** and multiple tables. Costs **2× the capacity**
of the equivalent non-transactional operations — real ACID, priced accordingly.

### Transactional write
Every condition must pass or the whole thing rolls back.
**Use when:** an operation must not half-apply — debit one account and credit another,
create an order and decrement stock together.
```bash
awslocal dynamodb transact-write-items --transact-items '[
  {"Update":{
    "TableName":"Accounts",
    "Key":{"accountId":{"S":"A"}},
    "UpdateExpression":"SET balance = balance - :amt",
    "ConditionExpression":"balance >= :amt",
    "ExpressionAttributeValues":{":amt":{"N":"50"}}
  }},
  {"Update":{
    "TableName":"Accounts",
    "Key":{"accountId":{"S":"B"}},
    "UpdateExpression":"SET balance = balance + :amt",
    "ExpressionAttributeValues":{":amt":{"N":"50"}}
  }}
]'
```
If A's balance is below 50, neither update is applied.

### Transactional read
A consistent snapshot across items — no other transaction can interleave.
**Use when:** reading several items that must agree with each other.
```bash
awslocal dynamodb transact-get-items --transact-items '[
  {"Get":{"TableName":"Accounts","Key":{"accountId":{"S":"A"}}}},
  {"Get":{"TableName":"Accounts","Key":{"accountId":{"S":"B"}}}}
]'
```

### Transaction constraints
- No two operations in one transaction may target the **same item** — a validation error,
  not a conflict.
- 100 items and 4 MB per transaction.
- `TransactionCanceledException` carries per-item reasons in `CancellationReasons` — that
  is where you find out *which* condition failed.

## Index Operations

### Add a GSI to an existing table
Backfilling is asynchronous and consumes capacity; the index is unusable until
`IndexStatus` is `ACTIVE`.
**Use when:** a new access pattern appears. On a large table, expect this to take a while.
```bash
awslocal dynamodb update-table \
  --table-name Orders \
  --attribute-definitions AttributeName=status,AttributeType=S \
  --global-secondary-index-updates '[{
    "Create":{
      "IndexName":"status-index",
      "KeySchema":[{"AttributeName":"status","KeyType":"HASH"}],
      "Projection":{"ProjectionType":"KEYS_ONLY"}
    }}]'
```

### Delete a GSI
Frees its storage and capacity immediately.
**Use when:** an index no longer serves a query. Unused GSIs cost storage and a write
unit on every base-table write.
```bash
awslocal dynamodb update-table \
  --table-name Orders \
  --global-secondary-index-updates '[{"Delete":{"IndexName":"status-index"}}]'
```

### Check index build status
`ACTIVE` means queryable; `CREATING` means still backfilling.
**Use when:** waiting on a new index before switching traffic to it.
```bash
awslocal dynamodb describe-table --table-name Orders \
  --query 'Table.GlobalSecondaryIndexes[].{Name:IndexName,Status:IndexStatus,Backfilling:Backfilling}'
```

### Sparse index pattern
An item is only written into an index if it **has** the index's key attributes. Items
missing them are absent from the index entirely — often exactly what you want.
**Use when:** "find the few unprocessed records" in a huge table. Write the flag on
creation, `REMOVE` it when processed, and the index stays tiny.
```bash
# item enters the index
awslocal dynamodb update-item --table-name Orders \
  --key '{"customerId":{"S":"CUST#55"},"orderDate":{"S":"2026-07-25"}}' \
  --update-expression "SET needsReview = :y" \
  --expression-attribute-values '{":y":{"S":"1"}}'

# item leaves the index
awslocal dynamodb update-item --table-name Orders \
  --key '{"customerId":{"S":"CUST#55"},"orderDate":{"S":"2026-07-25"}}' \
  --update-expression "REMOVE needsReview"
```

## Capacity & Throughput

### The units

```
1 RCU = 1 strongly consistent read  of up to 4 KB per second
      = 2 eventually consistent reads of up to 4 KB per second
      = 0.5 transactional reads

1 WCU = 1 write of up to 1 KB per second
      = 0.5 transactional writes
```

Sizes round **up**. A 5 KB item costs 2 RCU strongly consistent, not 1.25. A 0.2 KB write
costs a full 1 WCU.

### Billing modes

| | On-demand (`PAY_PER_REQUEST`) | Provisioned |
|---|---|---|
| Pricing | Per request | Per hour of reserved capacity |
| Scaling | Instant, automatic | Manual, or auto-scaling with lag |
| Best for | Spiky, new, or unknown traffic | Steady, predictable traffic |
| Cost at high steady load | ~6–7× more | Much cheaper |
| Throttling | Rare | When you exceed provisioned units |

Start on-demand. Move to provisioned once you have weeks of real traffic data showing a
stable shape.

### Switch billing mode
Allowed once every 24 hours.
**Use when:** traffic has settled into a predictable pattern.
```bash
awslocal dynamodb update-table --table-name Orders --billing-mode PAY_PER_REQUEST
```

### Change provisioned capacity
Increases apply quickly; decreases are limited per day.
**Use when:** a known load change — a launch, a backfill, a seasonal peak.
```bash
awslocal dynamodb update-table \
  --table-name Orders \
  --provisioned-throughput ReadCapacityUnits=50,WriteCapacityUnits=25
```

### The per-partition ceiling

Table-level capacity is not the only limit. A **single partition** caps at 3000 RCU and
1000 WCU regardless of how much you provision:

```
Provisioned: 10,000 RCU across the table
All traffic hits one partition key
                    │
                    ▼
         throttled at 3000 RCU
         7,000 RCU sit unused
         → ProvisionedThroughputExceededException
```

Adaptive capacity absorbs short bursts automatically, but a sustained hot key still
throttles. The fix is always a better partition key or write sharding — never more
provisioned capacity.

## TTL

Automatic expiry and deletion. Free — deletions consume no write capacity.

### Enable TTL
The attribute must hold a **Unix epoch time in seconds** (not milliseconds, not ISO-8601).
A wrong unit is the usual reason nothing expires.
**Use when:** sessions, caches, verification codes, GDPR retention windows.
```bash
awslocal dynamodb update-time-to-live \
  --table-name Sessions \
  --time-to-live-specification "Enabled=true,AttributeName=expiresAt"
```

### Write an item with an expiry
Items without the attribute never expire — TTL is opt-in per item.
**Use when:** any item with a natural lifetime.
```bash
awslocal dynamodb put-item \
  --table-name Sessions \
  --item "{\"sessionId\":{\"S\":\"sess-abc\"},\"expiresAt\":{\"N\":\"$(($(date +%s) + 3600))\"}}"
```

### Check TTL configuration
```bash
awslocal dynamodb describe-time-to-live --table-name Sessions
```

### TTL caveats
- Deletion happens **within ~48 hours** of expiry, not at it. Expired items remain
  readable in the meantime.
- If correctness depends on expiry, **also filter on the timestamp at read time**. Never
  rely on TTL alone for access control.
- Deletions do appear in Streams, flagged with `userIdentity.principalId = "dynamodb.amazonaws.com"`.

## Streams

An ordered change log of every write, retained 24 hours. The foundation for
event-driven work, replication, and materialised views.

### Enable a stream
View types: `KEYS_ONLY`, `NEW_IMAGE`, `OLD_IMAGE`, `NEW_AND_OLD_IMAGES`.
**Use when:** triggering Lambda on change, syncing to OpenSearch, audit logs, CDC.
`NEW_AND_OLD_IMAGES` is the useful default — it lets a consumer see what actually changed.
```bash
awslocal dynamodb update-table \
  --table-name Orders \
  --stream-specification StreamEnabled=true,StreamViewType=NEW_AND_OLD_IMAGES
```

### Get the stream ARN
```bash
awslocal dynamodb describe-table --table-name Orders \
  --query 'Table.LatestStreamArn'
```

### Read stream records manually
Normally a Lambda trigger does this; reading by hand is for debugging.
**Use when:** verifying records are being produced with the shape you expect.
```bash
SHARD=$(awslocal dynamodbstreams describe-stream --stream-arn <STREAM_ARN> \
  --query 'StreamDescription.Shards[0].ShardId' --output text)
ITER=$(awslocal dynamodbstreams get-shard-iterator --stream-arn <STREAM_ARN> \
  --shard-id "$SHARD" --shard-iterator-type TRIM_HORIZON \
  --query 'ShardIterator' --output text)
awslocal dynamodbstreams get-records --shard-iterator "$ITER"
```

### Stream guarantees
- Ordered **per partition key**, exactly like SQS FIFO message groups. No global ordering.
- Each change appears exactly once in the stream — but your consumer may be invoked more
  than once, so it must be idempotent.
- 24-hour retention. A consumer down longer than that loses records permanently.

## Single-Table Design

The advanced pattern: put every entity type in one table with generic key names, and
overload the sort key to encode relationships.

```
Table AppData      PK (partition)     SK (sort)              other attributes
                   ─────────────      ─────────              ────────────────
user profile       USER#42            PROFILE                name, email
user's order       USER#42            ORDER#2026-07-25       total, status
user's order       USER#42            ORDER#2026-09-02       total, status
user's address     USER#42            ADDR#home              street, city
                   ─────────────      ─────────
product            PROD#SKU-1         META                   title, price
product review     PROD#SKU-1         REVIEW#2026-07-01#u42  rating, body
```

One Query per access pattern, no joins:

```
PK = USER#42                                  → the user and everything they own
PK = USER#42, begins_with(SK, "ORDER#")       → just their orders
PK = USER#42, SK = "PROFILE"                  → just the profile
PK = USER#42, begins_with(SK, "ORDER#2026-07")→ July's orders
```

Each of those is a single contiguous read on one partition. The equivalent relational
version is three joins.

### Inverted index for the reverse direction

Adding a GSI with the keys swapped answers the mirror-image question:

```
BASE                              GSI1  (PK=SK, SK=PK)
PK=USER#42  SK=ORDER#1001         PK=ORDER#1001  SK=USER#42
PK=USER#88  SK=ORDER#1001         PK=ORDER#1001  SK=USER#88

"what does this user own?"        "who is attached to this order?"
```

```bash
awslocal dynamodb create-table \
  --table-name AppData \
  --attribute-definitions \
      AttributeName=PK,AttributeType=S \
      AttributeName=SK,AttributeType=S \
  --key-schema \
      AttributeName=PK,KeyType=HASH \
      AttributeName=SK,KeyType=RANGE \
  --global-secondary-indexes '[{
      "IndexName":"GSI1",
      "KeySchema":[
        {"AttributeName":"SK","KeyType":"HASH"},
        {"AttributeName":"PK","KeyType":"RANGE"}],
      "Projection":{"ProjectionType":"ALL"}
    }]' \
  --billing-mode PAY_PER_REQUEST
```

### When not to do this

Single-table design trades readability and flexibility for read efficiency. It demands
that you know your access patterns up front, and it makes ad-hoc querying genuinely
painful. For a small service, or one whose query patterns are still moving, separate
tables are easier to live with and the performance difference rarely matters.

## Type Reference

Every attribute value in the API is a single-key map naming its type:

| Descriptor | Type | Example |
|---|---|---|
| `S` | String | `{"S":"hello"}` |
| `N` | Number (sent as a string) | `{"N":"42"}` |
| `B` | Binary (base64) | `{"B":"ZGF0YQ=="}` |
| `BOOL` | Boolean | `{"BOOL":true}` |
| `NULL` | Null | `{"NULL":true}` |
| `L` | List (ordered, mixed types) | `{"L":[{"S":"a"},{"N":"1"}]}` |
| `M` | Map (nested object) | `{"M":{"city":{"S":"Tokyo"}}}` |
| `SS` | String Set (unordered, unique) | `{"SS":["a","b"]}` |
| `NS` | Number Set | `{"NS":["1","2"]}` |
| `BS` | Binary Set | `{"BS":["ZGF0YQ=="]}` |

Notes:
- Numbers travel as **strings** to preserve precision — `{"N":"42"}`, never `{"N":42}`.
- Sets cannot be empty; write the attribute out instead of leaving an empty set.
- Only `S`, `N` and `B` may be used as key attributes.
- Empty strings are allowed in non-key attributes, but **not** in key attributes.

## Limits

```
Item size                       = 400 KB (including attribute names)
Partition key value             = 2048 bytes max
Sort key value                  = 1024 bytes max
Query / Scan page               = 1 MB (then paginate via LastEvaluatedKey)
BatchGetItem                    = 100 items / 16 MB
BatchWriteItem                  = 25 items  / 16 MB
TransactWriteItems              = 100 items / 4 MB
TransactGetItems                = 100 items / 4 MB
LSI per table                   = 5   (creation time only, never removable)
GSI per table                   = 20
Partition throughput            = 3000 RCU / 1000 WCU
Partition size                  = ~10 GB
Item collection with an LSI     = 10 GB hard cap
Table name                      = 3–255 characters
Expression length               = 4 KB
Nesting depth                   = 32 levels
Stream retention                = 24 hours
TTL deletion delay              = up to 48 hours after expiry
```

## Troubleshooting Checklist

| Symptom | Likely cause | Fix |
|---|---|---|
| `ValidationException: Invalid ... reserved keyword` | Used `status`, `name`, `size`, `count`, `data`, `year`… directly | Alias via `--expression-attribute-names '{"#s":"status"}'` |
| `ValidationException: Query condition missed key schema element` | No partition key `=` in the key condition | Supply the partition key; move other predicates to a filter |
| Query returns nothing but data exists | Querying the table when the attribute is only a GSI key | Add `--index-name`, or check the key values byte-for-byte |
| `ProvisionedThroughputExceededException` | Hot partition, or genuinely under-provisioned | Check key distribution first; more capacity will not fix a hot key |
| Scan is slow and expensive | Missing access pattern | Add a GSI keyed on what you filter by |
| Cannot add an LSI | LSIs are creation-time only | Recreate the table, or use a GSI |
| `--consistent-read` rejected on an index | GSIs are eventually consistent, always | Use an LSI, or read through to the base table |
| Read right after a write returns stale data | Default eventual consistency | Add `--consistent-read` (base table / LSI only) |
| `ConditionalCheckFailedException` | Guard failed — item exists, version moved, wrong state | Expected; re-read and retry |
| `TransactionCanceledException` | One condition failed, or two ops touched the same item | Read `CancellationReasons` for the per-item reason |
| Item rejected as too large | Over 400 KB | Store the blob in S3, keep the key in the item |
| Sort key range returns wrong items | Numeric values stored as unpadded strings | Zero-pad to fixed width, or use type `N` |
| Filter did not reduce the bill | Filters apply after the read | Change the key design; filters never save capacity |
| TTL items never disappear | Milliseconds instead of seconds, or attribute name mismatch | Epoch **seconds**; verify with `describe-time-to-live` |
| Expired items still returned | Deletion lags up to 48 h | Also filter on the timestamp at read time |
| GSI query returns partial items | Projection is `KEYS_ONLY` or `INCLUDE` | Project the attributes, or fetch from the base table |
| Writes cost more than expected | Every GSI adds a write per base-table write | Drop unused indexes |
