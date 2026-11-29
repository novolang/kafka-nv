# Changelog

All notable changes to kafka-nv are recorded here. The format is
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
package follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
with the pre-1.0 rule that a breaking change bumps the MINOR number.

## [0.1.1] — 2026-11-29

### Changed

- kafkagroup calls `math.min` where it held a private `smaller`.  No signature and no answer changes.
- The toolchain floor is 0.26.3, the release that has these calls.

## [0.1.0] — 2026-10-11

**Every body implemented.** The interface 0.0.1 published carries 141
`todo()` bodies and this release replaces all of them: the codec's
faults become this package's faults, the membership state machine runs,
the assignors compute, the producer buffers and flushes, the consumer
fetches and commits, and the administrative reads answer. The
declarations, the effect rows, the doc comments and the README are
0.0.1's, with the corrections listed under Changed.

### Added

- **`tests/kafka_impl_tests.nv`** — the middle the interface suites and
  the edge suite leave. The partitioner's modulo against the reference
  implementation's keys, the range and round-robin assignors against
  tables worked out by hand (including the member whose share is empty,
  which Kafka's own assignors must still give an entry), the
  subscription and assignment encodings round-tripped, the
  next-offset arithmetic, the linger measured from the batch's own
  instant, the per-batch and per-request ceilings, the reset policy
  names, the cluster snapshot's answers by name and its `-1` for what
  it does not name, and the refusals in `check_options` and
  `check_config`. No broker and no reply.
- **`tests/kafka_client_edge_tests.nv`** — the socket half against a
  fake broker on the loopback interface: a listener, a connection, and
  the bytes a real broker would send, built by the same codec a real
  one would be read with. What it pins is mostly refusals, because a
  refusal is what is easy to get wrong: a fetch the broker failed is
  not an empty poll, a fetch session the broker refused is not an empty
  poll either, a partition with no leader is a refresh and not an empty
  read, a metadata read naming a topic the broker does not have is a
  fault rather than a topic with no partitions, a broker that refuses
  the newest `ApiVersions` is retried at v0, and a commit at a
  superseded generation is refused.
- **A produce that was answered, and one that was not.** `flush`
  groups the pending batches by leader and pipelines one produce
  request per group; the edge suite answers one with a base offset and
  asserts the result carries it and that the batch has left the pending
  list, and accepts another and then says nothing, asserting that the
  flush answers a fault with the batch still pending. A client that
  read a reply that never came as "written" would report a write that
  may never have happened and lose the records at exit, which is the
  failure this pin exists for.
- **The rest of the edge suite, added with the coverage sweep.** A size
  whose earliest or latest end is refused is a fault and not a size, and
  nothing is asked after the end that was refused; a `send_only` write
  and a pipeline to a socket closed under the connection are each
  `KclientConnectionLost` rather than a write that went; an `acks = 0`
  flush over that socket answers its per-batch fault with the batch
  still pending, because answering `Ok` with a per-batch fault is
  `flush`'s design and the assertion is per batch; a member's group
  instance id is read out of a JoinGroup reply at the version whose
  reply carries one, over a negotiated connection; and the group
  surface's refusals are driven at the OffsetFetch version whose reply
  carries a top-level error code rather than at the earliest one, where
  a refusal cannot be said at all.

### Changed

- The module headers no longer say every body is a `todo()`, which was
  true of 0.0.1 and is not true of this release.
- `kafkagroup`'s module comment and `novo.toml` now say FIVE functions
  declare `[net, time]` — `join`, `sync`, `heartbeat`, `commit_offsets`
  and `fetch_offsets`. 0.0.1 said four, because 0.0.1's own prose
  described `fetch_offsets` as the one that reads rather than one of
  the five.
- The two `// cov: skip` markers in `kafkaconn` are gone. Both excused
  the `ApiVersions` v0 retry — the version chosen for a connection that
  has negotiated nothing, and the fallback arm of `handshake`. The edge
  suite now runs a broker that refuses v3 with `UNSUPPORTED_VERSION` and
  answers the retry, which reaches both, so they are covered lines and
  a marker over them would be a lie. (0.1.0 does carry `// cov: skip`
  markers, on the lines this package's own suites cannot reach; see
  Known.)
- **`kafkaadmin.group_lag` answers its "a partition the group holds
  but the brokers do not place" fault from a single exit.** On this
  toolchain an early `return` while a local the tail moves into the
  answer is still live leaks that local and everything reachable from
  it, so the fault raised from inside the loop stranded the whole
  connection: the edge suite's fake broker measured it as every verdict
  green beside `novo --leak-check: 11 object(s) leaked`, exit 23, three
  runs of three. The fault is now recorded in locals and answered at
  the one exit, which is behaviour-identical — the first unplaced
  partition still stops the read and is still the one named. Filed as
  `memory-perceus/an-early-return-skips-the-release-of-a-call-bound-local-the-tail-moves`;
  collapse it back to the `return` when that filing closes.
- **`kafkaadmin.partition_sizes` is collapsed to one exit for the same
  reason, and the edge suite measured the same leak.** It reads both ends
  of every partition in a loop whose tail moves the connection into the
  answer, so a fault raised from inside the loop with `!` stranded the
  same connection graph: the suite's three-exchange test was green beside
  `novo --leak-check: 11 object(s) leaked`, exit 23. The two faults are
  now recorded in locals and answered at the one exit, and the behaviour
  is unchanged — the first end that does not come back stops the read and
  is the fault named. Sighted on the same filing.
- `kafka-codec-nv` is named by a PATH while the two are staged side by
  side, and the commented range beside it is `^0.1.0` — not 0.0.1's
  `^0.0.1`, which under the caret rule admits exactly that one release
  and could not see 0.1.0 at all. `novo.lock` follows: the entry for
  that package is a path source until the range goes back.
- The producer suite's header said "RED ON PURPOSE"; it now says what
  the suite buys.
- The README's Tests section names `kafka_impl_tests`.

### Known

- **The publish dry-run cannot pass here, and the coverage gate it
  carries therefore never runs.** The dependency on kafka-codec-nv is a
  path dependency while the two are staged side by side, and
  `novo pkg publish` refuses a path dependency before it reaches its
  shard and coverage stage. So the five shard rows and the coverage
  line are NOT measured on this release — not measured low, not
  measured at all — and no shard row or excused-region list is written
  here by hand to stand in for them. The number in the bullet below is
  this author's own measurement, taken by hand and labelled as such.
- **Measured line coverage of this package's own `src/` is 1486 of 1582
  instrumented lines (94%)**, from `novo test tests --cov=report
  --report=lcov`, merged over the seven suites: 96 uncovered lines, and
  every one of them carries a `// cov: skip` marker at its site with the
  reason it cannot be reached. Per module: `kafkaclienterror` 74/74,
  `kafkaproducer` 274/275, `kafkaconn` 228/233, `kafkaconsumer`
  345/421, `kafkagroup` 284/294, `kafkaadmin` 281/285. This is a hand
  measurement, taken the way the gate takes one — the same merged lcov
  report over the same seven suites, and the gate's own marker rule
  applied to the shortfall — because the publish dry-run above stops
  before its coverage stage. The markers are in the source and ARE what
  that stage reads, so this number is the gate's own the moment it can
  run; it is stated here by hand only because nothing prints it yet.
- **What the 96 lines are, and why each is a marker rather than a
  test.** 41 of them are the group flow of `kafkaconsumer.subscribe`
  itself, which is excused for a measured reason of its own (the next
  bullet); 31 are `kafkaconsumer`'s private helpers whose only caller is
  that flow (`offset_of`, `epoch_of_offset`, `partition_missing`,
  `covers`, `offset_in`, `partition_list`, `positions_wanted`); 19 are
  the `_` completeness arm of a `match` over a decoded response enum
  (`kafkaadmin` 2, `kafkaconn` 4, `kafkaconsumer` 2, `kafkagroup` 10,
  `kafkaproducer` 1), which cannot be reached because the codec picks
  the response by the api key the correlation id was sent under, so a
  reply of another api's shape cannot arrive; 2 are
  `kafkaconsumer.coordinator_fault`'s two arms, whose caller has just
  been answered a snapshot naming the group's coordinator; 1 is
  `kafkaconn.step`'s "an answer is already in hand" return, which
  `await_replies` drains the exchange ahead of; 1 is
  `kafkaadmin.sizes_of`'s "a partition `late` names was not in `early`"
  arm, which `asked_from` refuses first — `sizes_of`'s sibling
  negative-offset arm IS reachable and the edge suite reaches it; and 1
  is the "the coordinator lookup missed" arm of `kafkaadmin`'s group
  read, which cannot fire for the reason above it.
- **The group flow of `subscribe` is excused, and its driver is not an
  `@test`, because the flow aborts a module process.** The driver is
  kept beside a note at the end of `tests/kafka_client_edge_tests.nv`
  (`subscribe_group_over`). Re-attached as an `@test`, it PASSES when it
  is the only thing in the process, and inside the module it takes the
  process down after it returns — `malloc_consolidate(): unaligned
  fastbin chunk detected`, SIGABRT, deterministic over three runs, with
  and without the leak checker, and again on the final code, the
  module's other 51 tests green beside it (51 passed, 1 failed, and
  `novo test tests` 6 of 7 modules). So the flow's lines carry
  `// cov: skip` markers that name the measurement, and the driver waits
  for the defect behind it to close. One shape the flow reads on the way
  is an element of a decoded nested list, filed as
  `memory-perceus/an-interpolation-of-a-list-element-drops-the-list-s-reference`,
  whose History carries the measurement.
- **A producer's one connection is one broker.** `flush` reports a
  batch whose leader is elsewhere with that leader's address instead of
  writing it to a broker that would refuse it, and the caller connects
  where the leader is. `flush` does not open a connection, and it does
  not own the snapshot: a metadata refresh is the caller's, which is
  what `with_cluster` is for.
- **A consumer's fetch opens a connection per leader and closes it
  again.** A consumer holds one connection — the one its `KconnCluster`
  names the coordinator by — and join, sync, heartbeat and commit go
  over it; a consumer whose connection is to another broker is refused
  with both addresses named rather than left to the broker's
  `NOT_COORDINATOR`. A consumer that leaked a socket per poll would run
  out of descriptors long before it ran out of records.
- **The abort list is the one a partition's own fetch answer carried.**
  A transaction that began before the fetch's first offset and aborted
  within it is dropped; one whose abort arrives in a later fetch is
  not. Catching that one means tracking the abort list per partition
  across fetches, which is transaction state and this release has none.
- **Three administrative writes still cannot be implemented over
  kafka-codec-nv 0.1.0.** `kafkaadmin.create_topic`, `delete_topic` and
  `create_partitions` need `CreateTopics`, `DeleteTopics` and
  `CreatePartitions`, which that release does not encode. Their
  signatures answer `KclientNotSupported` naming the key, so the gap is
  visible in the interface rather than hidden behind a `todo()`.
  `kafkaadmin.supports` answers the same table.
- **No SASL, and therefore no authenticated broker.** `SaslHandshake`
  and `SaslAuthenticate` are not encoded by kafka-codec-nv 0.1.0
  either. Kafka's SASL exchange is a pair of ordinary requests, so this
  is a later release of that package and then of this one.
- **No TLS.** `KconnTransport` has one arm.
- **No transactions and no `cooperative-sticky` assignor.** Both are
  named in the README's "What is not included", with what each would
  need.
- **The fake broker is this package's own bytes, and its limits are a
  cluster's behaviour and not a client's.** Leader movement, a
  rebalance between two members and a broker restart mid-batch are not
  reachable from a loopback listener; that gate is a real Kafka, a
  single-broker container for the produce and fetch paths and a
  three-broker one for leader movement and rebalances.
- **A codec leak is worked around in the dependency and not here, and
  it is filed.** `kafka-codec-nv`'s `### Known` records that a `match`
  which rebuilds a `Result` around a call made through a function-typed
  struct field leaks a cell per call on 0.20.2 — every verdict green and
  `the run leaked`, exit 23 — and that package carries the two helpers
  that avoid the shape. Filed as
  `memory-perceus/a-match-that-rebuilds-the-result-of-a-call-through-a-fn-typed-struct-field-leaks`.
  This package reaches a codec only through `kafkarecords` and never
  rebuilds a `Result` around a call through a function-typed field of
  its own, so no run of its suites printed `the run leaked`.
- **`memory-perceus/a-list-element-of-a-nested-struct-field-reads-back-empty`**
  — reading an element out of a list that is a field of a struct field
  answers the element's own list field empty on novo 0.20.2. The
  assignment assertions in `tests/kafka_impl_tests.nv` flatten the
  nested lists with `for` walks instead of indexing them, and the site
  names the filing. The workaround is at the site and not in `src/`.
- **`language/closed/a-qualified-struct-literal-is-a-parse-error`** —
  `mm.Inner { … }` is `E1002` in expression position; the fix is in
  0.20.3 and the installed 0.20.2 still refuses it, including as a list
  literal element. No site in this package carries the qualified
  spelling: every literal is the bare name after a `use`. The filing
  carries the sighting as its third.

This release requires novo 0.23.0 or later.

## [0.0.1] — 2026-09-17

**The interface, published before anyone implements it.** Every public
type and function carries its full signature, its effect row and its
doc comment; every body is `todo()`; the release is recorded
`implemented = false`.

### Added

- `kafkaproducer` — the load-bearing decision, and it is a row rather
  than a type: `send` is `[]`. It chooses the partition, checks the
  record against the ceilings, appends it to a batch and answers whether
  the batch must now go out; `flush` is the only function in the module
  that writes to a socket, and `should_flush` declares `[time]` alone
  because a linger deadline is a clock read and nothing else. The
  consequence is that the whole of a producer's batching — the
  partitioner, the size ceilings, the compression choice, the record
  that is too large — is a pure function, testable with a thousand
  records of known sizes and no cluster. A producer whose batching is
  entangled with its socket is one whose batching is tested by watching
  a broker's metrics. `KproducerAck` is an enum rather than the
  protocol's `0`, `1` and `-1`, and `with_idempotence` refuses a
  configuration whose `acks` or in-flight limit would make idempotence a
  lie.
- `kafkagroup` — membership as a state machine, and twenty of its
  twenty-four functions are `[]`. The member id, the generation, the
  leadership, the transitions an error code causes, the two
  `ConsumerProtocol` encodings and the leader's assignment computation
  are all pure, so the part of a Kafka client that is hardest to test
  needs no coordinator to test. `on_error` treats
  `MEMBER_ID_REQUIRED`, `REBALANCE_IN_PROGRESS`, `ILLEGAL_GENERATION`
  and `UNKNOWN_MEMBER_ID` as transitions rather than failures, because
  they are how group membership works; a client that surfaced them as
  errors from Kafka would turn the ordinary operation of a consumer
  group into an application-visible fault. `assign` is public and pure
  because the assignor runs in the group's leader and not in the broker.
- `kafkaconn` — the socket, the one-round-trip `ApiVersions` handshake
  and TWO caches. The metadata cache says which broker leads which
  partition; the coordinator cache says which broker manages which
  group. They come from different requests, they move independently and
  they go stale independently, so there are two refresh calls, two
  staleness predicates and two `kafkaclienterror` questions rather than
  one of each. `is_stale` takes the instant instead of reading a clock,
  so a cache policy is a pure function. `KconnTransport` has one arm
  today and is where TLS goes.
- `kafkaconsumer` — the fetch loop, and two decisions this package
  refuses to make for a program. `KconsumerReset` has a third arm,
  `KconsumerRefuse`, and `default_config` uses it: starting at the
  earliest offset replays the retention window and starting at the
  latest loses whatever arrived while the consumer was away, and both
  are catastrophic in some deployment. `auto_commit` is off for the same
  reason — leaving it on chooses at-most-once delivery on the program's
  behalf. `positions_after` keeps the next-offset arithmetic in one
  place, which is the most common off-by-one in the field.
- `kafkaadmin` — the reads a broker answers over `Metadata`,
  `ListOffsets` and `OffsetFetch`, including `group_lag`, which takes
  two requests to two different brokers and is the one number an
  operator asks for. It is here rather than in `kafkaconsumer` because
  the program that wants it is a dashboard, and building a consumer to
  answer a monitoring question would join the group and change what is
  being measured.
- `kafkaclienterror` — three sources of failure kept apart, because a
  codec refusal, a broker error code and a socket failure need three
  different responses. The codec's faults are wrapped whole rather than
  re-declared. Four predicates rather than one: retriable, stale
  metadata, stale coordinator, and whether the socket itself must be
  replaced.

### Known

- **The publish dry-run cannot pass yet, and that is expected.** The
  dependency on kafka-codec-nv is a PATH dependency while the two are
  staged side by side, and `novo pkg publish` refuses a path dependency
  — a path in a published tarball sends a consumer to a directory that
  does not exist. The line becomes `kafka-codec-nv = "^0.0.1"` once
  kafka-codec-nv 0.0.1 is on the registry, and the publish dry-run
  passes then. Every other gate is green today. This is the one gate
  that cannot pass until kafka-codec-nv is published.
  *(Superseded in 0.1.0: the range beside the path line is `^0.1.0` —
  a `^0.0.x` caret admits exactly that one release — and the refusal is
  still where it was, so the dry-run still stops before its coverage
  stage.)*
- `novo test` is red, and that is this release's expected state: every
  assertion in the five suites reaches `not implemented:
  kafka-nv.<module>.<fn>`. *(Superseded in 0.1.0, which implements all
  141 of them and is green.)*
- **Three administrative writes cannot be implemented over
  kafka-codec-nv 0.0.1.** `kafkaadmin.create_topic`,
  `delete_topic` and `create_partitions` need `CreateTopics`,
  `DeleteTopics` and `CreatePartitions`, which that release does not
  encode. Their signatures are published and they answer
  `KclientNotSupported` naming the key, so the gap is visible in the
  interface rather than hidden behind a `todo()` that will one day do
  something else. `kafkaadmin.supports` answers the same table.
- **No SASL, and therefore no authenticated broker.**
  `SaslHandshake` and `SaslAuthenticate` are not encoded by
  kafka-codec-nv 0.0.1 either. Kafka's SASL exchange is a pair of
  ordinary requests, so this is a later release of that package and then
  of this one, not a redesign of either.
- **No TLS.** `KconnTransport` has one arm. Kafka has no in-band TLS
  negotiation, so the arm a TLS release adds carries its configuration
  and is used from the first byte.
- **No transactions and no `cooperative-sticky` assignor.** Both are
  named in the README's "What is not included", with what each would
  need.
- **The test suites exercise the connecting surface against a closed
  port.** That reaches each function's refusal path and nothing else.
  The implementation's own gate has to be a real Kafka, and a
  three-broker one for leader movement and rebalances, which a single
  broker cannot show. *(Superseded in 0.1.0: the suites answer real
  framed bytes from a fake broker on the loopback interface, so the
  connecting surface is asserted against replies and not only against a
  refused connection. Leader movement, a mid-fetch rebalance and a
  broker restart are still a real cluster's to show.)*
