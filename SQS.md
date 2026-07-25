# Amazon SQS & DLQ — Wiki / Quick Checklist

> Replace `<QUEUE_URL>`, `<DLQ_URL>`, `<FIFO_QUEUE_URL>`, `<RECEIPT_HANDLE>` with real values.
> Examples use `awslocal` (LocalStack). Swap `awslocal` → `aws` for real AWS; every flag is identical.

## Contents
- [Mental model](#mental-model)
- [Queue types](#queue-types)
- [Core concepts (MessageGroupId, VisibilityTimeout, …)](#core-concepts)
- [Create queues](#create-queues)
- [Queue discovery](#queue-discovery)
- [Send / receive / delete](#send--receive--delete)
- [Batch operations](#batch-operations)
- [Inspect queue](#inspect-queue)
- [Modify queue attributes](#modify-queue-attributes)
- [Dead Letter Queue (DLQ)](#dead-letter-queue-dlq)
- [FIFO queue features](#fifo-queue-features)
- [Purge / delete](#purge--delete)
- [Attribute reference](#attribute-reference)
- [Defaults & limits](#defaults--limits)
- [Troubleshooting checklist](#troubleshooting-checklist)

## Mental Model

A message's life cycle — nearly every SQS gotcha maps to one of these arrows:

```
send-message
     │
     ▼
[ DelaySeconds ticking ]  ──► invisible, not receivable yet
     │
     ▼
   VISIBLE  ◄───────────────────────┐
     │                              │ VisibilityTimeout expires
     │ receive-message              │ (consumer crashed / too slow)
     ▼                              │
  IN FLIGHT (invisible) ────────────┘
     │                                 receive count++ each loop
     │ delete-message                        │
     ▼                                       │ receive count > maxReceiveCount
   GONE                                      ▼
                                          → DLQ
```

Three rules that follow from the diagram:
1. **Receiving does not delete.** You must call `delete-message` or the message comes back.
2. **A message that keeps coming back is being counted.** Once the count exceeds
   `maxReceiveCount`, it lands in the DLQ. No DLQ configured = infinite redelivery.
3. **Retention is a wall clock from enqueue time**, unaffected by receives.

## Queue Types

SQS has two queue *types* (Standard, FIFO). A **DLQ** is not a third type — it is a
normal Standard or FIFO queue that another queue points at via `RedrivePolicy`.

| | Standard | FIFO | DLQ |
|---|---|---|---|
| Ordering | Best-effort, not guaranteed | Strict order per `MessageGroupId` | Inherits its own type |
| Delivery | At-least-once (duplicates possible) | Exactly-once within dedup window (5 min) | Inherits its own type |
| Throughput | Nearly unlimited | 300 msg/s (3,000 batched); 70,000+ high-throughput mode | Inherits its own type |
| Name | Any | Must end in `.fifo` | Must match source type (FIFO source → `.fifo` DLQ) |
| Required send params | `--message-body` | `--message-body` + `--message-group-id` (+ `--message-deduplication-id` unless `ContentBasedDeduplication=true`) | Not sent to directly |
| Created by | `create-queue` | `create-queue --attributes FifoQueue=true` | `create-queue`, then attached via `RedrivePolicy` |

### Standard
Default. Highest throughput, lowest guarantees. Messages may arrive out of order and
more than once, so consumers must be **idempotent**.
**Use for:** work independent per message — thumbnails, emails, log fanout, cache
invalidation, webhook delivery.

### FIFO
Order and dedup guaranteed *per `MessageGroupId`*. Different group IDs process in
parallel; same group ID processes strictly one-at-a-time. Dedup window is 5 minutes,
keyed on `MessageDeduplicationId` (explicit) or body hash (`ContentBasedDeduplication=true`).
**Use for:** bank transactions, state machines, per-user event streams — anything where
replay or reorder corrupts state.

### DLQ (Dead Letter Queue)
A landing zone, not a distinct type. Source queue's `RedrivePolicy` sets
`maxReceiveCount`; once a message is received that many times without being deleted,
SQS moves it to the DLQ instead of redelivering. Catches poison-pill messages that
would otherwise loop forever.
- DLQ type must match source queue type.
- `MessageRetentionPeriod` counts from **original enqueue time**, not move time — set
  DLQ retention longer than source (often max, 14 days).
- Nothing drains a DLQ automatically. Inspect, fix bug, redrive.
- Alarm on DLQ `ApproximateNumberOfMessages > 0` — that is the failure signal.

## Core Concepts

### MessageGroupId (FIFO only, required)

The single most misunderstood SQS parameter. It is **both** the ordering key **and**
the parallelism key:

- Messages sharing a group ID are delivered **strictly in order**, one at a time. SQS
  will not hand you message #2 of a group until #1 is deleted or its visibility
  timeout expires.
- Messages in **different** groups are processed **concurrently** — separate consumers
  can work them simultaneously.

#### Do not confuse it with the message's own ID

These are two different fields answering two different questions. Getting this wrong is
the most common FIFO mistake:

| Field | Answers | Typical value |
|---|---|---|
| `--message-group-id` | "What must wait for what?" | A **foreign key** — `customer_id`, `order_id`, `account_id` |
| `--message-deduplication-id` | "Is this the same message sent twice?" | The row's **primary key** — `job-1001` |

If you set the group ID to each message's own primary key, every message lands in its
own group, nothing ever waits for anything, and FIFO buys you nothing but deduplication.

**Rule of thumb:** the group ID is the column you would `PARTITION BY`. It is almost
never the row's own PK.

#### Worked example — three jobs with PKs 1001, 1002, 1003

The right answer depends entirely on whether those jobs must run in order.

**Case A — jobs are independent.** Any order is fine, run them in parallel.

```bash
awslocal sqs send-message --queue-url <FIFO_QUEUE_URL> \
  --message-body '{"jobId":1001}' \
  --message-group-id job-1001 --message-deduplication-id job-1001
awslocal sqs send-message --queue-url <FIFO_QUEUE_URL> \
  --message-body '{"jobId":1002}' \
  --message-group-id job-1002 --message-deduplication-id job-1002
awslocal sqs send-message --queue-url <FIFO_QUEUE_URL> \
  --message-body '{"jobId":1003}' \
  --message-group-id job-1003 --message-deduplication-id job-1003
```
Three groups → three parallel consumers. Valid, but if this is your situation, ask why
you are on a FIFO queue at all — a Standard queue is cheaper and faster.

**Case B — jobs are pipeline steps.** 1001 must finish before 1002 starts.

```bash
awslocal sqs send-message --queue-url <FIFO_QUEUE_URL> \
  --message-body '{"jobId":1001}' \
  --message-group-id job-pipeline --message-deduplication-id job-1001
awslocal sqs send-message --queue-url <FIFO_QUEUE_URL> \
  --message-body '{"jobId":1002}' \
  --message-group-id job-pipeline --message-deduplication-id job-1002
awslocal sqs send-message --queue-url <FIFO_QUEUE_URL> \
  --message-body '{"jobId":1003}' \
  --message-group-id job-pipeline --message-deduplication-id job-1003
```
One group → strict order, one message in flight at a time. The PKs still differentiate
the messages, via the dedup ID.

**Case C — jobs belong to entities.** The usual real-world shape: group by the owner,
not by the job's own PK.

```bash
# jobs 1001 and 1003 belong to customer 55; job 1002 belongs to customer 88
awslocal sqs send-message --queue-url <FIFO_QUEUE_URL> \
  --message-body '{"jobId":1001,"customerId":55}' \
  --message-group-id customer-55 --message-deduplication-id job-1001
awslocal sqs send-message --queue-url <FIFO_QUEUE_URL> \
  --message-body '{"jobId":1002,"customerId":88}' \
  --message-group-id customer-88 --message-deduplication-id job-1002
awslocal sqs send-message --queue-url <FIFO_QUEUE_URL> \
  --message-body '{"jobId":1003,"customerId":55}' \
  --message-group-id customer-55 --message-deduplication-id job-1003
```
Guaranteed: job 1001 is **delivered** before job 1003 (same group, sent in that order),
and 1003 is not delivered while 1001 is still in flight.
Not guaranteed: where job 1002 lands relative to them — different group, runs in parallel.
Not guaranteed: that 1001 *succeeds* before 1003 runs. See below.

#### What the ordering guarantee actually says

The precise wording matters, because the loose version ("1001 is processed before 1003")
is not what SQS promises:

> Within one `MessageGroupId`, SQS **delivers** messages in the order they were **sent**,
> and does not deliver the next one until the current one is deleted or its visibility
> timeout expires.

Two consequences people get wrong:

**It is about delivery, not success.** SQS has no idea whether your consumer succeeded.
Its only notion of "done with this message" is `delete-message` — or giving up on it. If
1001 keeps failing and exhausts `maxReceiveCount`, it moves to the DLQ, the group
unlocks, and 1003 is delivered and processed normally:

```
1001 delivered → consumer throws → redelivered → throws → …
     → hits maxReceiveCount → moved to DLQ
     → group UNLOCKS
     → 1003 delivered and processed

net result: 1003 done, 1001 never was — ordering "held", the pipeline still broke
```

If a gap like that is unacceptable, the consumer has to detect it — carry an expected
sequence or version in the body and stall or alert when one is missing.

**It is about send order, not payload values.** SQS never looks inside the body. A job
with a lower PK sent later goes to the *tail* of its group, not the front:

```
t=0s   send job-1001  → SequenceNumber 1
t=1s   send job-1002  → SequenceNumber 2
t=2s   send job-1003  → SequenceNumber 3
t=60s  send job-1000  → SequenceNumber 4   ← last, not first

delivery order: 1001, 1002, 1003, 1000
```

`SequenceNumber` is assigned once at enqueue and never changes. Nothing reorders a
message already in the queue — not a lower ID, not a dedup ID, not priority (SQS has no
priority; use separate queues for that). Redriving a message out of the DLQ is a *new*
send, so it also lands at the tail with a fresh sequence number.

#### Choosing the granularity

```bash
# BAD — one group for everything. Whole queue is serialized to 1 message at a time.
--message-group-id all

# GOOD — order per customer. 10,000 customers = up to 10,000 parallel consumers,
# but each individual customer's events stay in order.
--message-group-id customer-8842

# ALSO GOOD — order per aggregate / entity
--message-group-id order-1001
--message-group-id account-7781
--message-group-id device-sensor-42
```

**Head-of-line blocking warning:** a poison message blocks its *entire group* until it
times out or hits the DLQ. Narrow groups limit the blast radius — another reason to pick
the smallest unit that must stay ordered.

### MessageDeduplicationId (FIFO only)

SQS drops any message with a dedup ID it has already seen in the last **5 minutes**.
Two ways to supply it:

```bash
# Explicit — you control the key. Use a natural business idempotency key.
--message-deduplication-id order-1001-payment-attempt-1

# Implicit — enable ContentBasedDeduplication, SQS SHA-256s the body for you
awslocal sqs set-queue-attributes --queue-url <FIFO_QUEUE_URL> \
  --attributes ContentBasedDeduplication=true
```

Trap: with content-based dedup, two *legitimately identical* messages (e.g. two
identical `{"ping":1}` heartbeats 30 s apart) collapse into one and the second is
**silently dropped** — the API still returns success. If duplicates are meaningful,
supply an explicit dedup ID.

### VisibilityTimeout

How long a received message stays hidden from other consumers while you work on it.

```
receive-message → hidden for VisibilityTimeout → if not deleted, becomes visible again
```

- **Too short** → the message reappears while you're still processing it → duplicate
  work, and the receive count climbs toward the DLQ for no reason.
- **Too long** → a crashed consumer's message sits invisible for that whole period
  before anyone can retry it.

Rule of thumb: set it to **p99 processing time × ~2**. If work occasionally runs long,
extend the timeout mid-flight instead of setting a large global value:

```bash
awslocal sqs change-message-visibility \
  --queue-url <QUEUE_URL> \
  --receipt-handle <RECEIPT_HANDLE> \
  --visibility-timeout 300
```

### Receipt handle

A per-receive token, **not** a message ID. Every time you receive the same message you
get a *new* receipt handle, and only the newest one works for delete/visibility calls.
Never cache or persist it — grab it from the receive response and use it right away.

### Long polling (ReceiveMessageWaitTimeSeconds)

Short polling (`0`, the default) returns immediately, often empty, and bills you for an
empty request. Long polling waits up to 20 s for a message to show up.

```bash
# Per-request
awslocal sqs receive-message --queue-url <QUEUE_URL> --wait-time-seconds 20

# Queue-wide default (preferred — set once, every consumer benefits)
awslocal sqs set-queue-attributes --queue-url <QUEUE_URL> \
  --attributes ReceiveMessageWaitTimeSeconds=20
```

Turn this on for essentially every queue: fewer API calls, lower cost, lower latency.

### DelaySeconds vs. visibility timeout

Both hide messages; different points in the life cycle.

| | `DelaySeconds` | `VisibilityTimeout` |
|---|---|---|
| Applies at | Send time | Receive time |
| Hides from | First delivery | Other consumers |
| Max | 900 s (15 min) | 43,200 s (12 h) |
| Typical use | "process this in 5 minutes" | "I'm working on it" |

FIFO note: FIFO queues do **not** support per-message `--delay-seconds`. Queue-level
`DelaySeconds` only.

## Create Queues

### Create a standard queue
Default queue. Unlimited throughput, best-effort ordering, at-least-once delivery.
**Use when:** messages are independent and your consumer is idempotent.
```bash
awslocal sqs create-queue \
  --queue-name worker-queue \
  --region ap-northeast-1
```

### Create a Dead Letter Queue (DLQ)
Just an ordinary queue at creation time — it only becomes a DLQ when another queue
points at it via `RedrivePolicy`.
**Use when:** you need somewhere for repeatedly-failing messages to land instead of
looping forever. Create it *before* the source queue's redrive policy.
```bash
awslocal sqs create-queue \
  --queue-name worker-dlq \
  --region ap-northeast-1
```

### Create a FIFO queue
Name **must** end in `.fifo` and `FifoQueue=true` is required at creation — it cannot
be toggled later.
**Use when:** ordering or deduplication is a correctness requirement.
```bash
awslocal sqs create-queue \
  --queue-name worker-queue.fifo \
  --attributes FifoQueue=true
```

### Create a FIFO queue with content-based deduplication
Lets you omit `--message-deduplication-id` on every send; SQS hashes the body instead.
**Use when:** message bodies are naturally unique (they carry an ID, timestamp, or
version). Avoid when identical bodies are legitimate.
```bash
awslocal sqs create-queue \
  --queue-name worker-queue.fifo \
  --attributes FifoQueue=true,ContentBasedDeduplication=true
```

### Create a queue fully configured in one shot
Everything at creation time so no queue ever runs briefly with unsafe defaults.
**Use when:** provisioning via script/IaC.
```bash
awslocal sqs create-queue \
  --queue-name worker-queue \
  --attributes VisibilityTimeout=120,ReceiveMessageWaitTimeSeconds=20,MessageRetentionPeriod=1209600
```

## Queue Discovery

### List all queues
Sanity check — confirms what actually exists in this region/endpoint.
**Use when:** starting work, or after a create seemingly did nothing (usually wrong region).
```bash
awslocal sqs list-queues
```

### List queues by name prefix
Filters noisy accounts down to one service's queues.
**Use when:** hunting for "that queue plus its DLQ".
```bash
awslocal sqs list-queues \
  --queue-name-prefix worker
```

### Get queue URL
Every other SQS call takes `--queue-url`, not a name. This is how you get it.
**Use when:** the first step of nearly any script.
```bash
awslocal sqs get-queue-url \
  --queue-name worker-queue
```

### Get queue ARN
ARNs (not URLs) are what IAM policies, redrive policies, SNS subscriptions, and Lambda
event source mappings consume.
**Use when:** wiring a DLQ, an SNS→SQS subscription, or an IAM policy.
```bash
awslocal sqs get-queue-attributes \
  --queue-url <QUEUE_URL> \
  --attribute-names QueueArn
```

### Capture the URL into a shell variable
Removes copy-paste errors from every subsequent command.
**Use when:** running more than one command against a queue.
```bash
QUEUE_URL=$(awslocal sqs get-queue-url --queue-name worker-queue --query QueueUrl --output text)
DLQ_ARN=$(awslocal sqs get-queue-attributes --queue-url "$DLQ_URL" \
  --attribute-names QueueArn --query 'Attributes.QueueArn' --output text)
```

## Send / Receive / Delete

### Send a message
The basic producer call. Returns `MessageId` and an MD5 of the body.
**Use when:** enqueuing one unit of work; smoke-testing a queue.
```bash
awslocal sqs send-message \
  --queue-url <QUEUE_URL> \
  --message-body "Hello World"
```

### Send a JSON payload
Bodies are just strings — SQS never parses them. JSON is convention, not a feature.
**Use when:** real workloads. Keep bodies small; put big blobs in S3 and send the key.
```bash
awslocal sqs send-message \
  --queue-url <QUEUE_URL> \
  --message-body '{"orderId":1001,"action":"charge","amountCents":4999}'
```

### Send a delayed message
Message stays invisible for N seconds before it can ever be received. Max 900 s.
**Use when:** scheduled retries, cooldowns, "email them in 10 minutes". Not supported
per-message on FIFO queues.
```bash
awslocal sqs send-message \
  --queue-url <QUEUE_URL> \
  --message-body "Delayed Message" \
  --delay-seconds 30
```

### Send with message attributes
Structured metadata alongside the body. Consumers can route on it without parsing the
payload; SNS filter policies match on it.
**Use when:** routing, tracing (trace IDs), typed events, priority hints.
```bash
awslocal sqs send-message \
  --queue-url <QUEUE_URL> \
  --message-body '{"orderId":1001}' \
  --message-attributes '{
    "eventType": {"DataType":"String","StringValue":"OrderCreated"},
    "retryCount":{"DataType":"Number","StringValue":"0"},
    "traceId":  {"DataType":"String","StringValue":"abc-123"}
  }'
```

### Receive a message
Pulls up to 1 message by default. **Does not delete it** — it goes in flight for
`VisibilityTimeout` seconds.
**Use when:** consuming, or eyeballing what's on the queue.
```bash
awslocal sqs receive-message \
  --queue-url <QUEUE_URL>
```

### Receive up to 10 messages (max per call)
10 is the hard API ceiling. One call instead of ten = 10× fewer requests.
**Use when:** any real consumer loop; draining a queue.
```bash
awslocal sqs receive-message \
  --queue-url <QUEUE_URL> \
  --max-number-of-messages 10
```

### Receive with long polling
Waits up to 20 s for a message rather than returning empty immediately.
**Use when:** always, on a polling consumer. Cuts empty-receive cost and latency.
```bash
awslocal sqs receive-message \
  --queue-url <QUEUE_URL> \
  --max-number-of-messages 10 \
  --wait-time-seconds 20
```

### Receive with a short visibility timeout
Overrides the queue default for this receive only.
**Use when:** peeking at the queue during debugging and you want messages to return to
visibility quickly. Careful: each peek increments the receive count toward the DLQ.
```bash
awslocal sqs receive-message \
  --queue-url <QUEUE_URL> \
  --visibility-timeout 5
```

### Receive with system + message attributes
Exposes `ApproximateReceiveCount` (how many times this message has been delivered) and
your custom attributes.
**Use when:** debugging redelivery loops — the receive count tells you how close a
message is to the DLQ.
```bash
awslocal sqs receive-message \
  --queue-url <QUEUE_URL> \
  --message-attribute-names All \
  --attribute-names All
```

### Delete a processed message
Acknowledgement. Until this call, the message is still owned by the queue.
**Use when:** immediately after successful processing. Missing this is the #1 cause of
"why is my message processed twice?".
```bash
awslocal sqs delete-message \
  --queue-url <QUEUE_URL> \
  --receipt-handle <RECEIPT_HANDLE>
```

### Extend visibility on an in-flight message (heartbeat)
Buys more time without raising the queue-wide timeout.
**Use when:** processing time is unpredictable — call periodically from a worker while
it's still busy.
```bash
awslocal sqs change-message-visibility \
  --queue-url <QUEUE_URL> \
  --receipt-handle <RECEIPT_HANDLE> \
  --visibility-timeout 300
```

### Return a message to the queue immediately (nack)
Sets visibility to 0 so another consumer can pick it up right now.
**Use when:** you know you can't handle it (wrong shard, downstream down) and want a
fast retry instead of waiting out the timeout. Note this still increments receive count.
```bash
awslocal sqs change-message-visibility \
  --queue-url <QUEUE_URL> \
  --receipt-handle <RECEIPT_HANDLE> \
  --visibility-timeout 0
```

### Receive → delete in one shell pipeline
Handy manual "consume one message" for testing.
**Use when:** verifying end-to-end locally.
```bash
RH=$(awslocal sqs receive-message --queue-url "$QUEUE_URL" \
  --query 'Messages[0].ReceiptHandle' --output text)
awslocal sqs delete-message --queue-url "$QUEUE_URL" --receipt-handle "$RH"
```

## Batch Operations

Batches carry up to **10 entries** or **256 KB total**, whichever hits first. Batch
calls return per-entry `Successful` and `Failed` lists — a 200 response does **not**
mean every entry succeeded. Always inspect `Failed`.

### Send a batch
Up to 10× cheaper and faster than looping single sends.
**Use when:** any bulk enqueue — backfills, fanout, load tests.
```bash
awslocal sqs send-message-batch \
  --queue-url <QUEUE_URL> \
  --entries '[
    {"Id":"1","MessageBody":"job-1"},
    {"Id":"2","MessageBody":"job-2"},
    {"Id":"3","MessageBody":"job-3","DelaySeconds":60}
  ]'
```
`Id` is a batch-local handle for correlating results only — unrelated to `MessageId`.

### Send a FIFO batch
Same batching, plus the FIFO-required fields per entry.
**Use when:** bulk-loading an ordered stream. Entries in one batch preserve their order
within a group.
```bash
awslocal sqs send-message-batch \
  --queue-url <FIFO_QUEUE_URL> \
  --entries '[
    {"Id":"1","MessageBody":"evt-1","MessageGroupId":"account-A","MessageDeduplicationId":"a1"},
    {"Id":"2","MessageBody":"evt-2","MessageGroupId":"account-A","MessageDeduplicationId":"a2"}
  ]'
```

### Delete a batch
Acknowledge up to 10 messages in one call.
**Use when:** paired with `--max-number-of-messages 10` in a consumer loop.
```bash
awslocal sqs delete-message-batch \
  --queue-url <QUEUE_URL> \
  --entries '[
    {"Id":"1","ReceiptHandle":"<RECEIPT_HANDLE_1>"},
    {"Id":"2","ReceiptHandle":"<RECEIPT_HANDLE_2>"}
  ]'
```

### Change visibility in a batch
Bulk-extend or bulk-nack.
**Use when:** a batch worker needs more time on all its messages at once.
```bash
awslocal sqs change-message-visibility-batch \
  --queue-url <QUEUE_URL> \
  --entries '[
    {"Id":"1","ReceiptHandle":"<RECEIPT_HANDLE_1>","VisibilityTimeout":300},
    {"Id":"2","ReceiptHandle":"<RECEIPT_HANDLE_2>","VisibilityTimeout":300}
  ]'
```

## Inspect Queue

All counts are **approximate** — SQS is distributed. Treat them as trends, not ledgers.

### Number of visible messages
Backlog waiting to be picked up.
**Use when:** checking depth, deciding whether to scale consumers, verifying a purge.
Growing steadily = consumers can't keep up.
```bash
awslocal sqs get-queue-attributes \
  --queue-url <QUEUE_URL> \
  --attribute-names ApproximateNumberOfMessages
```

### Number of in-flight messages
Received but not yet deleted — actively being worked (or abandoned by a dead consumer).
**Use when:** diagnosing stalls. High and not falling = consumers are hanging or
crashing before delete. Hard cap: 120,000 (Standard) / 20,000 (FIFO).
```bash
awslocal sqs get-queue-attributes \
  --queue-url <QUEUE_URL> \
  --attribute-names ApproximateNumberOfMessagesNotVisible
```

### Number of delayed messages
Sent but still inside their `DelaySeconds` window.
**Use when:** "I sent it, why is it not there?" — check here before assuming loss.
```bash
awslocal sqs get-queue-attributes \
  --queue-url <QUEUE_URL> \
  --attribute-names ApproximateNumberOfMessagesDelayed
```

### View all queue attributes
Full config + all counters in one call.
**Use when:** first look at an unfamiliar queue; confirming a `set-queue-attributes`
actually applied.
```bash
awslocal sqs get-queue-attributes \
  --queue-url <QUEUE_URL> \
  --attribute-names All
```

### Get several specific attributes
Cheaper, quieter output than `All`.
**Use when:** scripted health checks.
```bash
awslocal sqs get-queue-attributes \
  --queue-url <QUEUE_URL> \
  --attribute-names ApproximateNumberOfMessages ApproximateNumberOfMessagesNotVisible VisibilityTimeout
```

### Peek without consuming — the honest caveat
There is **no** non-destructive peek in SQS. Any receive increments
`ApproximateReceiveCount` and can eventually push a message into the DLQ. Closest safe
approximation: receive with a tiny visibility timeout on a queue whose
`maxReceiveCount` is high.
```bash
awslocal sqs receive-message \
  --queue-url <QUEUE_URL> \
  --max-number-of-messages 10 \
  --visibility-timeout 1 \
  --attribute-names ApproximateReceiveCount
```

## Modify Queue Attributes

`set-queue-attributes` is a partial update — unlisted attributes keep their values.
Changes can take up to 60 s to propagate.

### Set default DelaySeconds
Applies to every newly sent message on this queue.
**Use when:** you want a global cooldown (e.g. let a DB write settle before the
consumer reads it). Prefer per-message `--delay-seconds` for one-offs.
```bash
awslocal sqs set-queue-attributes \
  --queue-url <QUEUE_URL> \
  --attributes DelaySeconds=30
```

### Set visibility timeout
The single most impactful tuning knob.
**Use when:** processing time changed. Too low → duplicate processing; too high → slow
recovery from crashes. Target p99 × 2.
```bash
awslocal sqs set-queue-attributes \
  --queue-url <QUEUE_URL> \
  --attributes VisibilityTimeout=60
```

### Set message retention (4 days)
How long an undelivered message survives. Range 60 s – 1,209,600 s (14 days).
**Use when:** matching your recovery window — retention must outlast your worst
expected outage, or the backlog silently evaporates.
```bash
awslocal sqs set-queue-attributes \
  --queue-url <QUEUE_URL> \
  --attributes MessageRetentionPeriod=345600
```

### Set retention to the 14-day maximum (typical for DLQs)
**Use when:** on a DLQ. Retention counts from *original* enqueue time, so a DLQ with
short retention discards evidence before anyone triages it.
```bash
awslocal sqs set-queue-attributes \
  --queue-url <DLQ_URL> \
  --attributes MessageRetentionPeriod=1209600
```

### Set receive wait time (long polling)
Queue-wide default so consumers don't each have to pass `--wait-time-seconds`.
**Use when:** basically every queue. 20 s is the max and the usual choice.
```bash
awslocal sqs set-queue-attributes \
  --queue-url <QUEUE_URL> \
  --attributes ReceiveMessageWaitTimeSeconds=20
```

### Set maximum message size (256 KB)
256 KB is both the default and the hard ceiling.
**Use when:** you want to *lower* it to fail fast on oversized payloads. For bigger
payloads, store in S3 and send the object key (the "claim check" pattern).
```bash
awslocal sqs set-queue-attributes \
  --queue-url <QUEUE_URL> \
  --attributes MaximumMessageSize=262144
```

### Enable content-based deduplication (FIFO)
Turns the body hash into the dedup key so sends don't need an explicit dedup ID.
**Use when:** bodies are naturally unique. See the trap in [Core concepts](#core-concepts).
```bash
awslocal sqs set-queue-attributes \
  --queue-url <FIFO_QUEUE_URL> \
  --attributes ContentBasedDeduplication=true
```

### Enable FIFO high throughput
Raises the per-queue ceiling well past 300 msg/s by allowing parallelism across
message groups.
**Use when:** a FIFO queue is throughput-bound and you have many distinct group IDs.
```bash
awslocal sqs set-queue-attributes \
  --queue-url <FIFO_QUEUE_URL> \
  --attributes DeduplicationScope=messageGroup,FifoThroughputLimit=perMessageGroupId
```

### Set a queue access policy
Resource policy governing who may send/receive. Required for cross-account access and
for letting SNS/EventBridge/S3 publish into the queue.
**Use when:** wiring an SNS topic or another account to your queue.
```bash
awslocal sqs set-queue-attributes \
  --queue-url <QUEUE_URL> \
  --attributes '{"Policy":"{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Principal\":{\"Service\":\"sns.amazonaws.com\"},\"Action\":\"sqs:SendMessage\",\"Resource\":\"arn:aws:sqs:ap-northeast-1:000000000000:worker-queue\"}]}"}'
```

## Dead Letter Queue (DLQ)

### Get DLQ ARN
The redrive policy needs the DLQ's **ARN**, not its URL — mixing them up is the most
common DLQ wiring error.
**Use when:** step 1 of attaching a DLQ.
```bash
awslocal sqs get-queue-attributes \
  --queue-url <DLQ_URL> \
  --attribute-names QueueArn
```

### Attach the DLQ to the source queue
`maxReceiveCount` = how many receives a message survives before being moved. It counts
*receives*, not exceptions — a consumer that crashes before delete burns a count too.
**Use when:** every production queue. 3–5 is a normal starting value; 1 gives no retry
at all.
```bash
awslocal sqs set-queue-attributes \
  --queue-url <QUEUE_URL> \
  --attributes '{"RedrivePolicy":"{\"deadLetterTargetArn\":\"arn:aws:sqs:ap-northeast-1:000000000000:worker-dlq\",\"maxReceiveCount\":\"5\"}"}'
```
Note the double encoding: `RedrivePolicy`'s value is a JSON *string* containing JSON.

### View the redrive policy
Confirms the DLQ is actually wired and shows the current `maxReceiveCount`.
**Use when:** messages are looping forever (usually: no redrive policy at all).
```bash
awslocal sqs get-queue-attributes \
  --queue-url <QUEUE_URL> \
  --attribute-names RedrivePolicy
```

### Detach the DLQ
Empty attributes removes the policy; messages will then redeliver indefinitely.
**Use when:** deliberately disabling dead-lettering. Rarely a good idea in production.
```bash
awslocal sqs set-queue-attributes \
  --queue-url <QUEUE_URL> \
  --attributes '{"RedrivePolicy":""}'
```

### Allow only one source queue to redrive into this DLQ
`RedriveAllowPolicy` sits on the **DLQ** and restricts who may use it as a target.
**Use when:** preventing accidental DLQ sharing across services.
```bash
awslocal sqs set-queue-attributes \
  --queue-url <DLQ_URL> \
  --attributes '{"RedriveAllowPolicy":"{\"redrivePermission\":\"byQueue\",\"sourceQueueArns\":[\"arn:aws:sqs:ap-northeast-1:000000000000:worker-queue\"]}"}'
```

### Inspect what's actually in the DLQ
Read the failures before you replay them — the receive count and body tell you whether
it's a poison message or an outage.
**Use when:** DLQ alarm fires. Always triage before redriving.
```bash
awslocal sqs receive-message \
  --queue-url <DLQ_URL> \
  --max-number-of-messages 10 \
  --attribute-names All \
  --message-attribute-names All
```

### Redrive: move messages back to the source queue (managed)
AWS-native replay. Starts an async task moving DLQ messages back.
**Use when:** the root cause is fixed and you want everything replayed.
```bash
awslocal sqs start-message-move-task \
  --source-arn arn:aws:sqs:ap-northeast-1:000000000000:worker-dlq \
  --destination-arn arn:aws:sqs:ap-northeast-1:000000000000:worker-queue \
  --max-number-of-messages-per-second 10
```

### Check / cancel a redrive task
```bash
awslocal sqs list-message-move-tasks \
  --source-arn arn:aws:sqs:ap-northeast-1:000000000000:worker-dlq

awslocal sqs cancel-message-move-task \
  --task-handle <TASK_HANDLE>
```
**Use when:** monitoring a large replay, or aborting one that's re-failing — throttle
with `--max-number-of-messages-per-second` so the replay doesn't re-break the consumer.

### Manual redrive (loop)
Portable fallback where the managed move task isn't available.
**Use when:** small DLQs, or environments lacking `start-message-move-task`.
```bash
while true; do
  MSG=$(awslocal sqs receive-message --queue-url "$DLQ_URL" \
        --max-number-of-messages 1 --output json)
  [ -z "$(echo "$MSG" | jq -r '.Messages // empty')" ] && break
  BODY=$(echo "$MSG" | jq -r '.Messages[0].Body')
  RH=$(echo   "$MSG" | jq -r '.Messages[0].ReceiptHandle')
  awslocal sqs send-message   --queue-url "$QUEUE_URL" --message-body "$BODY"
  awslocal sqs delete-message --queue-url "$DLQ_URL"   --receipt-handle "$RH"
done
```

### DLQ checklist
- [ ] DLQ created **before** the redrive policy references it
- [ ] DLQ type matches source (FIFO source → `.fifo` DLQ)
- [ ] `maxReceiveCount` set deliberately (3–5 typical, not 1)
- [ ] DLQ retention ≥ source retention (usually 14 days)
- [ ] CloudWatch alarm on DLQ `ApproximateNumberOfMessages > 0`
- [ ] `VisibilityTimeout` long enough that slow work isn't mistaken for failure
- [ ] Triage before redrive — a poison message replayed just returns to the DLQ

## FIFO Queue Features

### Send a message to a FIFO queue
`--message-group-id` is mandatory. Omit it → `MissingParameter` error.
**Use when:** any FIFO send. Pick the group ID as the narrowest ordering unit.
```bash
awslocal sqs send-message \
  --queue-url <FIFO_QUEUE_URL> \
  --message-body "Hello" \
  --message-group-id workers
```

### Send a deduplicated FIFO message
Explicit dedup ID: resends of the same ID within 5 minutes are silently dropped.
**Use when:** producer retries are possible (network timeouts) and you want exactly-once
enqueue. Use a natural business key.
```bash
awslocal sqs send-message \
  --queue-url <FIFO_QUEUE_URL> \
  --message-body "Hello" \
  --message-group-id workers \
  --message-deduplication-id msg-001
```

### Send ordered events for one entity
The canonical FIFO pattern — group by the entity whose ordering matters.
**Use when:** per-user/per-order/per-account state machines.
```bash
awslocal sqs send-message --queue-url <FIFO_QUEUE_URL> \
  --message-body '{"orderId":1001,"status":"CREATED"}' \
  --message-group-id order-1001 --message-deduplication-id order-1001-created

awslocal sqs send-message --queue-url <FIFO_QUEUE_URL> \
  --message-body '{"orderId":1001,"status":"PAID"}' \
  --message-group-id order-1001 --message-deduplication-id order-1001-paid
```
`CREATED` is guaranteed to be delivered before `PAID`.

### Receive from FIFO and see the group ID
`MessageGroupId` and `SequenceNumber` come back as system attributes.
**Use when:** verifying that your grouping strategy is doing what you think.
```bash
awslocal sqs receive-message \
  --queue-url <FIFO_QUEUE_URL> \
  --max-number-of-messages 10 \
  --attribute-names All
```

### FIFO gotchas
- Cannot convert Standard ↔ FIFO. Create a new queue.
- Per-message `DelaySeconds` unsupported; queue-level only.
- One slow message blocks its whole group (head-of-line blocking).
- Dedup window is fixed at 5 minutes and cannot be changed.
- In-flight cap is 20,000 (vs 120,000 for Standard).

## Purge / Delete

> **Destructive.** Neither command can be undone. Confirm the queue URL before running.

### Delete all messages from a queue
Wipes the queue's contents, keeps the queue and its configuration.
**Use when:** resetting a dev/test queue. Only callable once per 60 s, and deletion can
take up to 60 s — messages sent during that window may also disappear.
```bash
awslocal sqs purge-queue \
  --queue-url <QUEUE_URL>
```

### Delete a queue
Removes the queue itself. Takes up to 60 s; the name is unavailable for ~60 s after.
**Use when:** decommissioning. Delete the source queue's redrive policy first if a DLQ
still points at it.
```bash
awslocal sqs delete-queue \
  --queue-url <QUEUE_URL>
```

## Attribute Reference

| Attribute | Description | When you touch it |
|-----------|-------------|-------------------|
| `DelaySeconds` | Delay before new messages become visible (0–900 s) | Global cooldown before first delivery |
| `VisibilityTimeout` | Time a received message stays hidden (0–43,200 s) | Tune to p99 processing time × 2 |
| `MessageRetentionPeriod` | How long messages are retained (60 s–14 days) | Must outlast your worst outage |
| `MaximumMessageSize` | Max message size (1 KB–256 KB) | Lower it to fail fast on oversized payloads |
| `ReceiveMessageWaitTimeSeconds` | Long polling duration (0–20 s) | Set to 20 on nearly every queue |
| `RedrivePolicy` | DLQ target ARN + `maxReceiveCount` | Every production queue |
| `RedriveAllowPolicy` | Which sources may use this queue as a DLQ | Set on the DLQ to prevent sharing |
| `ApproximateNumberOfMessages` | Visible messages (backlog) | Scaling + DLQ alarms |
| `ApproximateNumberOfMessagesNotVisible` | In-flight messages | Stuck/crashing consumers |
| `ApproximateNumberOfMessagesDelayed` | Still inside `DelaySeconds` | "Where did my message go?" |
| `QueueArn` | Queue ARN | IAM, redrive, SNS, Lambda mappings |
| `FifoQueue` | FIFO enabled (creation-time only) | Cannot be changed later |
| `ContentBasedDeduplication` | FIFO dedup from body SHA-256 | When bodies are naturally unique |
| `DeduplicationScope` | `queue` or `messageGroup` | FIFO high throughput |
| `FifoThroughputLimit` | `perQueue` or `perMessageGroupId` | FIFO high throughput |
| `KmsMasterKeyId` | SSE-KMS key for encryption at rest | Compliance requirements |
| `Policy` | Resource access policy | Cross-account / SNS→SQS |

## Defaults & Limits

```
DelaySeconds                    = 0 seconds          (max 900 = 15 min)
VisibilityTimeout               = 30 seconds         (max 43200 = 12 hours)
MessageRetentionPeriod          = 4 days             (min 60 s, max 14 days)
MaximumMessageSize              = 262144 bytes       (256 KB, also the hard max)
ReceiveMessageWaitTimeSeconds   = 0 seconds          (max 20 = long poll ceiling)
MaxNumberOfMessages per receive = 1                  (max 10)
Batch entries per call          = 10 entries / 256 KB total
FIFO dedup window               = 5 minutes          (fixed, not configurable)
FIFO throughput                 = 300 msg/s, 3000 batched, 70000+ high-throughput
In-flight limit                 = 120,000 Standard / 20,000 FIFO
Purge cooldown                  = 1 per 60 seconds
Message attributes per message  = 10
```

## Troubleshooting Checklist

| Symptom | Likely cause | Check |
|---|---|---|
| Message processed twice | `delete-message` never called, or `VisibilityTimeout` shorter than processing time | `ApproximateReceiveCount`, then raise `VisibilityTimeout` |
| Message never arrives | Still delayed, or wrong region/endpoint | `ApproximateNumberOfMessagesDelayed`, `list-queues` |
| Messages loop forever | No `RedrivePolicy` attached | `get-queue-attributes --attribute-names RedrivePolicy` |
| DLQ filling up | Poison payload, or downstream outage | Read DLQ bodies + `ApproximateReceiveCount` before redriving |
| FIFO queue crawls | Every message shares one `MessageGroupId` | Receive with `--attribute-names All`, inspect group IDs |
| FIFO send rejected | Missing `--message-group-id` / `--message-deduplication-id` | Enable `ContentBasedDeduplication` or pass the ID |
| Duplicate FIFO message vanished | Same dedup ID (or identical body) within 5 min | Use a unique explicit `MessageDeduplicationId` |
| In-flight count stuck high | Consumers crashing before delete | `ApproximateNumberOfMessagesNotVisible` vs consumer logs |
| Backlog grows steadily | Consumers under-provisioned | `ApproximateNumberOfMessages` trend; scale out or batch |
| `receive-message` returns empty but count > 0 | Short polling hit an empty server | Add `--wait-time-seconds 20` |
| Delete fails: `ReceiptHandleIsInvalid` | Stale receipt handle (message was re-received) | Use the handle from the latest receive |
| Messages disappeared overnight | `MessageRetentionPeriod` expired | Raise retention |
