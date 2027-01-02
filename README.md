# dingo-operator

A Kubernetes operator for [Dingo](https://github.com/blinklabs-io/dingo), the Go
Cardano node. It manages the full lifecycle of Cardano relays and block
producers — including KES/operational-certificate monitoring and rotation,
Mithril bootstrap, and topology (with external relays) — aimed at secure, production mainnet block production for enterprise stake pool
operators.

> Status: early development (`v1alpha1`). The API may change.

## Features

- **Two CRDs.** `DingoNode` runs a node as a `relay` or a `blockProducer`;
  `DingoClient` authorizes a client certificate on the Bark services of the
  nodes it selects.
- **Env-var-driven Dingo workloads** as StatefulSets with a persistent DB
  volume, headless + client Services, and an optional PodMonitor.
- **Node health probes** use Dingo's dedicated listener on canonical
  `ghcr.io/blinklabs-io/dingo` images v0.70.13 and later: liveness stays
  healthy during sync, while readiness waits until the chain tip is within
  Dingo's configured slot-gap tolerance. Catching-up or stalled nodes are
  removed from client Services without being restarted. Older and custom
  images keep TCP probes.
- **Mithril bootstrap** via an init container running `dingo mithril sync`
  (native Go client, no external binary).
- **Topology management** — auto-wire in-cluster block-producer/relay peering,
  plus static/external relays merged into local roots.
- **Block-producer key handling** — stages KES/VRF/opcert from a Secret into a
  memory-backed `/keys` volume with mode `0600`, sets the `CARDANO_SHELLEY_*`
  env, and surfaces KES period / opcert state from the node's metrics. A
  delivered bundle is validated (opcert signature, pool binding, KES-key
  binding, counter, KES period) before the operator rolls the pod onto it; a
  refused bundle sets `KeysValid=False` and `Degraded=True` and is not rolled
  out. While it is refused, the live pod template is kept, so pod template
  changes from spec edits or operator upgrades are held too; other resources
  still reconcile. When the live template differs from the render, the
  `KeysValid` and `Degraded` messages say a pod template update is held. A missing Secret is reported the same way, and the running pod is not
  rolled onto a template that cannot mount it. The certificate may be named `opcert.cert` or `node.cert` (the dingo
  Helm chart's name), so a chart key Secret works unchanged; if both are present
  they must be identical, and it is staged at `/keys/opcert.cert` either way.
  The live pod keeps its staged keys when the Secret changes (unless
  `reloadInPlace`, below, loads a validated KES key and opcert). Any later pod
  recreation stages the Secret's current contents, so fix a refused bundle
  rather than leaving it in place.
  In `MonitorOnly` mode a valid replacement is reported but not approved,
  loaded, or rolled out; any pending staging approval is withdrawn and the pod
  template is held while its key checksum differs from the Secret. Switch to
  `Assisted` to deliver an externally managed replacement. Pod recreation
  initiated outside the operator still stages the Secret's current contents.
  With `spec.blockProducer.rotation.reloadInPlace: true`, a validated bundle
  that changes only the KES key and opcert is loaded into the running node
  instead of rolling the pod: after validating it, the operator records its
  digest in the `<name>-keys-approval` ConfigMap, a `sync-block-producer-keys`
  container stages it into `/keys`, and Dingo reloads it on its credential file
  watch. A node that signs through `signingAgent` has no staging container,
  approval ConfigMap or approval volume: Dingo takes a new opcert from the
  agent, and a pod restart stages the keys Secret's current opcert. The
  rotation completes when the node reports the new opcert counter
  (`status.opcert.loadedCounter`); if it does not within 10 minutes, the pod is
  rolled. A change to any other Secret entry (VRF key, vote key), a new pool,
  or an opcert that reuses the loaded counter (or one approved before the node
  has reported its counter, or one replacing an unconfirmed approval without a
  higher counter) always rolls the pod. A bundle loads in place only with a
  counter above the loaded one and the one the pod started with, which the pod
  template records (`dingo.blinklabs.io/keys-counter`, mirrored in
  `status.opcert.rolledCounter` until the node reports it). It needs a
  Dingo version that reloads credential files in place.
  An optional `vote.skey` key in the Secret (Leios BLS12-381 vote signing key,
  text envelope or raw hex scalar; `bls.skey`, the dingo Helm chart's name, is
  accepted in its place, and both may be present only if identical) is staged the same way and wired to
  `DINGO_LEIOS_VOTE_SIGNING_KEY_FILE`; without it nothing changes. It is checked
  with the rest of the bundle, including the scalar range Dingo requires, and
  `spec.environment` may neither point that variable elsewhere nor set it when
  no vote key is staged. On a network without Leios, Dingo logs a warning and
  ignores the key. Dingo no longer reads `DINGO_LEIOS_VOTER_PUBLIC_KEYS`; the
  vote key must be registered on chain for the pool.
- **Remote signing agent** — `spec.blockProducer.signingAgent` signs block
  headers through a remote Bursa KES agent, so the KES key never reaches the
  node. The keys Secret then needs only `vrf.skey` and the opcert: `kes.skey`
  is not required, checked, staged or passed to Dingo (one left in the Secret
  is ignored and noted in the `KeysValid` message), and the opcert is not
  bound to a local KES key, since Dingo checks it against the agent when it
  connects. Every other check, and the optional vote key, are unchanged. The
  operator sets Dingo's `CARDANO_SHELLEY_KES_AGENT_*` variables instead of
  `CARDANO_SHELLEY_KES_KEY` and refuses `spec.environment` overrides of them.
  The link is TLS unless `plaintext` is set; `serverSpkiSha256` pins the
  agent's key, and `clientCertSecretRef` names a Secret with `tls.crt` and
  `tls.key`, mounted read-only and read by the operator with the same grant
  as the keys Secret. While that Secret is missing, holds only half the pair,
  or does not load as a matching PEM pair, the pod template is held as for a
  refused keys bundle. Dingo v0.104.0 and later reads a renewed pair in place,
  so a renewal does not roll the pod. Older images load it at startup, so the
  operator rolls the pod when `tls.crt` or `tls.key` changes, through a separate
  checksum annotation that leaves the keys checksum alone. It does the same for
  an image whose version it cannot tell: set `spec.image.capabilityVersion` on
  a digest-pinned image to avoid the roll.
  The canonical Dingo image must be one that reads the remote agent settings;
  the default image and older tags are refused as `InvalidSpec` before the
  pod template changes. Dingo v0.93.0 is the first release that qualifies, so
  set `spec.image.tag` to v0.93.0 or later. Agent profiles, which let one agent
  serve several pools, need v0.94.0 or later; the operator does not check this.
  Custom repositories and tags that are not a version are trusted, as for
  `spec.tracing`.
  `plaintext` takes neither a pin nor a client certificate. The field is named
  for signing in general: Leios vote signing can move to the agent once Dingo
  and Bursa support it.

  `rotation.mode: Auto` rotates the key through the agent's control role on
  the same address. When rotation is due the operator runs `gen-staged-key`
  for the pool's profile (`controlProfile`, which may be omitted when the agent
  has one profile), has the cold signer issue the opcert for the returned
  verification key at the on-chain counter plus one, runs `install-key`, and
  writes the public opcert back to the keys Secret. No KES private key is
  created or stored by the operator. The agent admits only a client whose key
  is pinned in `control_client_spki_sha256` on that profile, so Auto needs
  `controlClientCertSecretRef` (a Secret with `tls.crt` and `tls.key`, read by
  the operator and never mounted into the node), TLS and `serverSpkiSha256`,
  which pins the control connection too. An agent that keeps keys in memory
  only loses them on restart and then reports no active key for the profile,
  refusing sign sessions, so the producer cannot forge. Under Auto the operator
  asks the agent's `info` about once a minute while the node is not due, and
  when the profile holds no key it issues one as above without waiting for the
  rotation to be due, once the on-chain counter is known and no failed attempt
  is backing off. An `info` that fails is not taken as a missing key. A pool
  list does the same per pool, with the pool's `agentProfile`, for each pool
  whose KES state the node reported in that reconcile; the node loads its
  credentials from the opcert, so a running pod reports a pool whether or not
  the agent holds its key. The same check runs when rotation is due and the
  staged opcert is still fresh. A step that fails before
  `install-key` leaves the previous key serving and the Secret unchanged, and
  retries after ten minutes as Auto does without an agent, reported in the
  `OpCertIssued` condition. A failure after `install-key`, such as a lost
  Secret write, is repaired on the retry: the operator reads the agent's
  `info` and, when the agent serves the next counter signed by the pool's cold
  key, writes that opcert instead of issuing another; when `info` does not
  answer, the attempt fails and is retried rather than issuing. The repair
  does not wait for the rotation to be due again: once the node reports
  forging with a counter above the Secret's, the operator writes the opcert
  the agent serves, even after the chain has recorded that counter. Auto requires
  `rotation.reloadInPlace`. The node takes the new opcert from the agent, and
  a node that already reports the new counter when the Secret is judged is not
  rolled onto it. Dingo starts only when the opcert in the keys Secret is the
  one the agent serves, or an older one for the same pool, so under Auto a
  delivered bundle with any other opcert is refused (`KeysValid` False,
  `OpCertRejected`) and the pod keeps running on what it loaded. While the
  agent does not answer, a new bundle is held with reason `OpCertUnverified`.

  Bursa authorizes an operational certificate through the caller's grant,
  which lists the exact KES verification keys it may certify
  (`opcerts[].kes_vkeys`), trusts the agent that staged the key
  (`opcerts[].kes_agents`, below), or both. When that grant refuses a new
  key, `status.conditions[OpCertIssued].message` includes the verification key
  in hex. Grant that key in the Bursa caller's `opcerts[].kes_vkeys`; the next
  retry offers the same key. For a local KES key, the operator retains it as
  `kes.pending.skey` in the keys Secret, promotes it to `kes.skey` after
  issuance, and removes the pending entry. For a signing agent, the operator
  reuses the agent's staged key. The pending key does not trigger a rollout.

  When the agent returns a `staged_key_attestation` with the staged key, the
  operator sends it to Bursa as `attestation` in the opcert request. Bursa
  decides such a request on the attestation alone, so it is accepted when the
  caller's grant trusts the agent through `opcerts[].kes_agents`. An agent
  with an attestation identity attests every key. A grant that lists only
  `kes_vkeys` therefore refuses the attested request, and the operator offers
  the same key again in that attempt without the attestation, which that grant
  accepts. If both are refused, the message names the key in hex to grant
  and keeps the reason the attestation was refused.
  Info does not report the attestation, so the operator reuses a staged key
  only while it still holds the attestation it received with that key (it is
  held in memory). After an operator restart the agent stages a new key
  instead.

  ```yaml
  blockProducer:
    poolId: <pool id, bech32 or hex>
    keys: { secretRef: producer-pool-keys }   # vrf.skey + opcert.cert
    rotation: { mode: Assisted }
    signingAgent:
      address: kes-agent.signing.svc:7000
      serverSpkiSha256: <64 hex characters>
      clientCertSecretRef: kes-agent-client
      # only with rotation.mode: Auto
      # controlClientCertSecretRef: kes-agent-control
      # controlProfile: pool-a
  ```
- **Several pools per node** — `spec.blockProducer.pools` lists the pools one
  node forges for (Dingo v0.94.0 or later, which the operator checks). Each
  entry has a `poolId` (bech32 or hex), `keys.secretRef` (that pool's `vrf.skey`
  and opcert) and an `agentProfile`; all share `spec.blockProducer.signingAgent`,
  which is required, since a pool list holds no local KES keys. It replaces
  `poolId` and `keys`: setting either beside `pools` is refused, as are
  duplicate pool IDs and duplicate agent profiles. The operator renders the
  list as Dingo's `blockProducerPools` in a ConfigMap (`<name>-pools`) mounted
  at `/etc/dingo/dingo.yaml`, the file the Dingo image reads when it is given
  no `--config`, stages each pool's keys under `/keys/<pool id>/`, and sets
  none of Dingo's single-pool variables (`CARDANO_SHELLEY_VRF_KEY`,
  `_KES_KEY`, `_OPERATIONAL_CERTIFICATE` and the `_KES_AGENT_*` settings, with
  or without the `CARDANO_` prefix), which Dingo refuses beside a pool list;
  `spec.environment` may not set them either. More than one pool is refused
  with Leios forging: `DINGO_RUN_MODE=leios` (or `CARDANO_DINGO_RUN_MODE`,
  which Dingo reads first) or the Musashi network refuses the spec. Otherwise
  several pools may hold vote keys on Dingo v0.100.0 or later: they are
  combined into `/keys/vote.skey`. Each must be a text envelope. On an older
  image, or as a raw hex scalar, a vote key leaves its pool out.

  Each pool's bundle is validated on its own, against its own pool ID and
  counters. A pool whose bundle fails (a missing Secret included) is left out of
  the pool list, the pod rolls once, and the others keep forging; the pool is
  reported in `status.pools` with `keysValid: false` and the reason, and the
  node is `Degraded`. Only when every bundle fails is the node refused as a
  whole and its live pod template kept, as for a refused single-pool bundle;
  the pools that template runs are still observed. In Auto rotation, a pool
  refused because its Secret holds an older opcert than one installed in the
  signing agent (its Secret write failed) is not left out: the live pod
  template is kept until the operator writes the agent's opcert back to the
  Secret. The counter is recorded in the pool's
  `status.pools[].pendingInstallCounter` before the agent installs it, and
  kept until an accepted bundle reaches it.
  `status.pools` also holds each pool's on-disk, on-chain (one
  node-to-client query reads all of them) and loaded opcert counters and KES
  periods, read from the `pool_id`-labelled series Dingo exposes with several
  pools, for every pool the running pod stages whatever its bundle's verdict.
  A pod running one pool exposes its series unlabelled; they are attributed by
  the `dingo.blinklabs.io/keys-pool` annotation of the scraped pod, read before
  and after the scrape, not by the StatefulSet template, which during a roll
  already records the next pools. When that pod changed between the reads or
  records no pools, unlabelled series are attributed to no pool, and pools
  without labelled series keep their status. `status.kes` is the pool with the
  fewest KES periods left, and `RotationDue` is true while any pool is due.

  `rotation.mode` may be `Assisted`, `MonitorOnly` or `Auto`. With `Auto` the
  operator rotates each pool that is due on its own KES state, as for a single
  pool above but through that pool's `agentProfile` and into that pool's
  `keys.secretRef` only: a pool that is not due is left alone, and the agent is
  not contacted while none is. A pool's refusal (an unread on-chain counter,
  say) does not hold back another; each attempted pool is reported in the
  `OpCertIssued` condition and as an Event naming it. The same prerequisites
  apply (`controlClientCertSecretRef`, TLS, `serverSpkiSha256`,
  `reloadInPlace`, `nodeToClient.enabled`, a cold signer that can issue),
  except that `controlProfile` is refused, since each pool names its profile,
  and a Bursa signer's `coldKeyHash` must be left empty, since the signer is
  asked for each pool's own cold key. The `secret` signer holds one cold key,
  so it is refused for more than one pool, and on mainnet as for a single
  pool. A pool whose Secret write failed after the agent installed its new key
  is repaired from what the agent serves, as for a single pool. An agent that
  lost a pool's key is not re-keyed. In `Assisted`, a new opcert in
  one pool's Secret reaches Dingo without rolling the pod: a container beside
  Dingo stages it once the operator has validated and approved it, and Dingo
  reloads it on its key file watch. Only a change to a pool's other Secret
  entries (its VRF key, vote key, anything but the opcert), to its profile or
  to the agent settings, or adding, removing or leaving out a pool, rolls the
  pod. `MonitorOnly` reports key-bundle changes, withdraws staging approval,
  and does not roll the pod for those key changes.

  ```yaml
  blockProducer:
    signingAgent:
      address: kes-agent.signing.svc:7000
      serverSpkiSha256: <64 hex characters>
      clientCertSecretRef: kes-agent-client
    rotation: { mode: Assisted }
    pools:
      - poolId: <pool id, bech32 or hex>
        keys: { secretRef: pool-a-keys }     # vrf.skey + opcert.cert
        agentProfile: pool-a
      - poolId: <pool id, bech32 or hex>
        keys: { secretRef: pool-b-keys }
        agentProfile: pool-b
  ```
- **Operational metrics** — the optional PodMonitor scrapes Dingo's complete
  Prometheus endpoint, including blockfetch delay and fetch duration, ledger
  block-apply batch latency, and the KES/opcert metrics used for status and
  rotation monitoring. Series carry the pod's `cardano_network`,
  `cardano_service` and `spec.podLabels` labels, and `instance` is the pod name.
  Grafana dashboards and Prometheus alert rules for the operator and its nodes
  are in [docs/dashboards](docs/dashboards/README.md).
- **Tracing and logging** — `spec.tracing` exports OpenTelemetry spans over
  OTLP/HTTP (endpoint, service name defaulting to the node name, sample ratio)
  and needs a Dingo image of v0.82.0 or later, which the operator checks before
  rendering. `spec.tracing.alwaysSamplePools` (bech32 or hex pool IDs, up to 64)
  traces those pools' blocks whatever the sample ratio. `spec.otlp` exports the
  node's logs and metrics over OTLP through the standard `OTEL_*` variables:
  endpoint, protocol (`grpc` or `http/protobuf`), `logs`, `metrics`, a
  `headersSecretRef` for `OTEL_EXPORTER_OTLP_HEADERS`, and extra
  `resourceAttributes`. `OTEL_RESOURCE_ATTRIBUTES` always carries the pod,
  namespace and node names (from the downward API) and `cardano.network.name`;
  `otlp: {}` adds only those attributes, for example to traces. Stdout logs
  and `/metrics` are unaffected. Both need Dingo v0.91.0 or later, checked
  before rendering. The OTLP endpoint, protocol and headers are the generic
  settings, so traces use them too when tracing has no endpoint of its own.
  `spec.logging` sets the node's log level and format; `json` suits Loki or
  ELK.
- **On-chain counter floor** — on a block producer with
  `blockProducer.nodeToClient.enabled` or `nodeToClient.enabled`, the operator
  reads the pool's authoritative opcert counter from the node over
  node-to-client local-state-query, publishes it as
  `status.opcert.onChainCounter`, and refuses a delivered certificate numbered
  below it (the chain would reject blocks forged with it). It fails open: an
  unreachable or unsynced node falls back to the operator's own last accepted
  counter, and the `OnChainCounterAvailable` condition says which applies.
  The operator dials the pods through the headless Service, in ordinal order,
  so a pod that is not ready yet (a producer waiting for its first KES key) is
  still read.
  The counter is read at the node's immutable tip, so a block that is later
  rolled back cannot lower a reading that was acted on, and a lower reading
  replaces a stored one older than 15 minutes. The `OpCertCounterConsistent`
  condition is False, with reason `AheadOfChain`, while the highest opcert
  counter any replica has loaded is more than one above an on-chain counter
  read within the last 15 minutes. It only reports, and it is removed while no
  such pair can be compared: an older reading, a failed scrape, or no loaded
  opcert.
  Reaching the port also needs the label
  `dingo.blinklabs.io/node-to-client=allowed` on the client pod — see the
  NetworkPolicy note below.
- **OpCert rotation** — `MonitorOnly`, `Assisted`, or full `Auto` issuance via a
  pluggable cold signer: Bursa keeps cold keys out of the cluster, while the
  in-cluster `secret` signer holds the cold key in a Secret and is for
  testnets only. See
  [Cold signer and Auto rotation](#cold-signer-and-auto-rotation).
- **Safe HA** — `SingleActive` is the only supported strategy: exactly one
  forger, with reschedule on failure. `ActiveStandby` is rejected by
  validation until fenced failover is implemented. A block producer gets
  a PodDisruptionBudget that keeps its one pod available, so `kubectl drain` of
  its node does not complete. Set
  `spec.blockProducer.podDisruptionBudget.enabled: false` to let a drain evict
  it; the operator then deletes the budget.
  A producer that signs through `spec.blockProducer.signingAgent` may run
  several pods with `spec.replicas`; `status.replicas` reports each one. Every
  pod forges, so the agent must refuse a second header for a signed slot: a
  Bursa KES agent of v0.23.0 or later does, and every pod must reach the same
  agent guard. A producer moving from a local KES key to an agent scales up
  only after its pods have rolled onto the agent.
- **Secure by default** — non-root, read-only root filesystem with writable
  `/tmp` and `/ipc` volumes, dropped capabilities, no privilege escalation,
  RuntimeDefault seccomp, no node service-account token, least-privilege RBAC,
  and ingress NetworkPolicies for all nodes (default-deny for block producers,
  with relay peers limited to node-to-node traffic). Node-to-client (port
  3002) is closed unless a client opts in: label the client pod
  `dingo.blinklabs.io/node-to-client=allowed`, and its namespace too when it is
  not the node's own. That label is the only way in — peers named in
  `topology.relayRefs` get the node-to-node port (`relayService.port`, default
  3001) and nothing else. Dingo also binds node-to-client to loopback until
  `blockProducer.nodeToClient.enabled` (a block producer) or
  `nodeToClient.enabled` (any role, including a relay) is set, so both the
  listener and the policy have to be opened deliberately. A relay that opts in
  is reachable in-cluster on port 3002 through its `<name>-private` Service.
  Metrics also require an explicit grant: label the operator and Prometheus
  client pods `dingo.blinklabs.io/metrics=allowed`, and their namespaces too
  when they differ from the node's. Apply these labels before upgrading;
  otherwise status and KES monitoring cannot scrape nodes. Metrics access does
  not grant node-to-client access.
  Set `spec.image.digest` to pin immutable image content; it overrides the tag
  in container references. New digest references also require
  `spec.image.capabilityVersion`, set to the Dingo release contained in the
  image. The operator uses that version to select the UID, health probes and
  optional feature support. Existing digest and tag pairs retain their current
  behavior while the digest and tag remain unchanged and no capability version
  was previously declared; add `capabilityVersion` before changing either value.
  Once declared, it must remain set while the image is digest-pinned.
  The operator records the version Ready on the data volume in
  `status.image.highestCapabilityVersion`: the highest declared version, or
  the lower one an allowed downgrade rolled out. It refuses an image whose
  `capabilityVersion` is lower, or does not parse as a semantic version
  (`Degraded` and `Ready=False`, reason `ImageDowngradeRefused`), because
  Dingo's database migration cannot be reversed. The StatefulSet keeps its pod
  template; it is still scaled to zero when duplicate-forger fencing, below,
  requires it. After restoring an older volume, or when the schema is known to
  be compatible, set `spec.image.allowDowngradeFrom` to the version the message
  names. It applies while the recorded version equals it, so further lower
  images are accepted until the node is Ready on one; the recorded version
  then drops to that image's, and the field should be removed. Images without
  a `capabilityVersion` are not checked.

Only one block producer may forge per pool on a network. When two DingoNodes on
the same network share a pool ID (any namespace, hex or bech32), or share a keys
Secret (same namespace, whatever network each names), the older one
by creation time, then namespace/name, keeps the keys. The newer is set
`Degraded=True` and `Ready=False` with reason `DuplicateForger`, its
StatefulSet is scaled to zero if it exists (across namespaces only when the
older node's keys Secret holds the pool's keys, as described below), and it is
re-checked every requeue interval. One cold key may register the same pool ID on
several networks, so a pool shared across networks is not a conflict. The network
is the one Dingo gets from the node's effective environment, including
`spec.environment` overrides, and for a workload from the environment of its
`dingo` container: `CARDANO_NETWORK_MAGIC` when it is a non-zero number, the
magic of the named `CARDANO_NETWORK` when the magic is unset or zero. A network
that cannot be resolved (an unparseable or out-of-range magic, an unknown name,
a value from a Secret or ConfigMap, `envFrom`, a container command or
arguments, which can override it, or no `dingo` container) matches any
network. Copies of one key bundle under different Secret names count as the
same keys: the pool is also read from the cold key in the opcert. The newer
node resumes only after the older DingoNode is gone and its StatefulSet is
scaled to zero or removed with all its pods finished, since deleting a
DingoNode does not stop its pod at once. Likewise the older node is held until
a newer one already running with the same keys has stopped, and an older node
whose spec fails validation holds the pool only while its workload runs. Any
other block-producer workload still running the same keys, whatever DingoNode
now carries its name, also holds them. A pod holds the pool it staged until it
stops, even after its node's poolId and keys Secret move to another pool: the
pod template records it in `dingo.blinklabs.io/keys-pool` when it is first
rendered or its keys change. A template rendered before that annotation existed
gains it only at its next keys change, normally the next KES rotation, so
adding it does not restart running producers; until then every pod it starts is
judged by its keys Secret and its `dingo.blinklabs.io/keys-checksum`: a pod
whose checksum equals another producer's keys staged the same bundle. Its
keys Secret names its pool only while that checksum equals the Secret's. Once
its keys are replaced, the pod may still forge a pool recorded nowhere, so
until it stops every other block producer is refused, without halting. A
producer already running still rolls when its own pod staged the pool its keys
now name, as for a KES rotation: the pod records that pool, or records no pool
but the keys checksum its keys Secret has now. A producer whose own pod is of
unknown pool too waits, since the other pod may have staged the pool its keys
now name. A refused producer keeps its template, which mounts its keys Secret
by name, so any recreation of its pod, including a `kubectl delete` or the
loss of its Kubernetes node, stages the Secret's current contents. A refused
producer is therefore also scaled to zero when its keys Secret no longer holds
the keys its template was rendered with, unless the new keys are for the pool
the template records, as after a KES rotation; a template that records no pool
halts on any new keys. The same rule applies to a node whose spec fails
validation, such as a block producer without `spec.topology`: its template is
held too, so it is scaled to zero on such a key change while the spec stays
invalid. Two legacy producers whose keys are replaced in the same
window hold each other and are both scaled to zero; the first whose rival pod
stops rolls onto its new keys, and the other resumes, with its pool recorded,
once the first one's old pod has stopped. A pod stays unknown while its own
node's keys are refused or missing, since its template is held. Anyone who may
create a pod can make one unknown, and so keep every block producer that is not
running from starting. A pod that records no keys checksum is judged by its
keys Secret. Besides that held template, only two kinds of
evidence scale a running producer to zero: an older valid DingoNode
naming the same pool or keys, and the workload of a live DingoNode that shares
them, meaning the StatefulSet that DingoNode controls or a pod that StatefulSet
controls, matched by UID. The workload of a newer valid DingoNode does not
stop a producer already running beside it in the same namespace, or in two
namespaces both listed in the operator's `--forger-fence-namespaces`: the newer
one is stopped instead. Across namespaces either kind counts only when that
DingoNode's keys Secret holds the KES signing key its opcert certifies for the
shared pool, or when both namespaces are listed: a pool ID, or an opcert copied
from a block header, is public, so a DingoNode in another namespace that only
names the pool refuses without halting. A refusal that does not halt never
hides one that does. Owner references are set by whoever creates the object,
so this trusts anyone who may create pods or StatefulSets in the producer's
namespace, or in the namespace of a DingoNode whose keys Secret holds the
pool's keys, and anyone who may create or edit a DingoNode in a listed
namespace: an edited DingoNode keeps its age. A
producer's own pods are only those controlled, by UID, by the StatefulSet it
controls; a pod that only carries its name label is another workload. A
workload no live DingoNode
accounts for, including one whose DingoNode is gone, refuses without halting:
it keeps a producer that is not running from starting, and withholds template
rolls, including KES and opcert rotation, from a running one until it stops or
is removed. Anyone who may create a pod can label and annotate one, so such a
workload stops a running producer only through its held template: when the
producer's keys move to another pool, or change at all under a template that
records no pool, it is scaled to zero as described above. These checks read StatefulSets and
pods from the API server, so the operator needs `list` on pods. A failed lookup
is not a refusal: the reconcile returns the error and leaves the workload as it
is. The exception is another block producer's keys Secret the operator may not
read with its current permissions: only that node's pool ID and Secret name
count, and if its workload is running the reconcile fails closed.

A node with `spec.blockProducer.pools` claims every listed pool and every
listed keys Secret: a pool in its list conflicts with another node's `poolId`
or list on the same network, and the refusal message names the pool. Signing
through `spec.blockProducer.signingAgent` exempts no pair: two pool-list nodes,
or a pool-list node and a single-pool node, that share a pool are fenced like
any other pair. A pool left out of the pod for its keys stays claimed, since the
spec and the Secret still name it. Its pod template records the pools it staged
as a sorted, comma-separated `dingo.blinklabs.io/keys-pool`, and mounts one
Secret per pool.

A producer whose spec now names a signing agent but whose held template still
signs with a local KES key stays at zero replicas until the agent template
applies.

### Upgrading with agent-signed producers

An earlier release did not fence producers that both sign through
`spec.blockProducer.signingAgent`, so a pair of one pool may be running when you
upgrade. Within one namespace the operator now scales the newer DingoNode to
zero and refuses it (`DuplicateForger`); the older keeps running.

Across namespaces a pool ID is public and an agent bundle holds no KES key, so
the operator cannot verify custody and does not stop either producer: both are
refused as duplicates (Degraded) and keep forging. Either delete one DingoNode
and confirm its pods have terminated, or have the cluster admin start the
operator with `--forger-fence-namespaces=ns-a,ns-b`. When both namespaces are
listed the operator fences the pair as it does within one namespace, for every
producer pair, agent-signed or not. Anyone who may create or edit a DingoNode
in a listed namespace can then stop a producer in another listed namespace, so
list only namespaces one party controls.

## Cold signer and Auto rotation

`spec.blockProducer.rotation.coldSigner` selects who signs the opcert when
`rotation.mode` is `Auto`.

| `coldSigner.type` | Use | Fields |
|---|---|---|
| `bursa` (default) | Bursa signer service; the cold key stays outside the cluster. | `endpoint` (https URL), `mtlsSecretRef` (Secret with `tls.crt`, `tls.key`, optionally `ca.crt`), `coldKeyHash`, optional `profile` |
| `secret` | The cold key is a cardano-cli text envelope in the `cold.skey` entry of a Secret in the cluster. Testnets only. | `secretRef`, optional `allowMainnet` |
| `none` | Assisted and MonitorOnly, which never issue. | none |

`coldKeyHash` is the hex blake2b-224 hash of the cold verification key and
must equal the pool ID in hex under Auto, even when `poolId` is bech32.
`profile` names the Bursa signer profile that holds the cold key and is needed
only when the signer holds the same key in several profiles. The `secret`
signer is refused under Auto when `spec.network` is `mainnet` or
`spec.networkMagic` is 764824073, because it keeps the cold key in the cluster.
`allowMainnet: true` lifts that refusal for a network that reuses the mainnet
magic without being Cardano mainnet; set it only when the cold key does not
guard a mainnet pool or funds. It is refused with any signer type other than
`secret`. `none` cannot issue under Auto.

Validation refuses Auto unless the spec has both of these:

- `spec.blockProducer.nodeToClient.enabled: true` or
  `spec.nodeToClient.enabled: true`, so the operator can read the on-chain
  opcert counter.
- A cold signer that can issue: `bursa` with an https `endpoint`,
  `mtlsSecretRef` and a `coldKeyHash` equal to the pool ID, or `secret` with a
  `secretRef` on a non-mainnet network or with `allowMainnet: true`.

Auto also needs `spec.networkMagic` on any network the operator does not know
by name. Validation requires it only for `network: custom`; on another unknown
name the spec is accepted, but the operator cannot derive the magic, so the
counter query never runs. `OnChainCounterAvailable` is then False with reason
`UnknownNetworkMagic`, and once rotation falls due each issuance attempt sets
`OpCertIssued` False with reason `OnChainCounterUnknown`.

Under Auto the operator writes each new opcert, and the new KES key unless a
signing agent holds it, to the keys Secret. Do not re-apply that Secret from
Helm or GitOps after creation: an upgrade would restore the old KES key.
Create it once and keep it out of reconciliation without deleting it: removing
it from a Helm release or from a pruning GitOps source deletes the live Secret,
and with it the rotated KES key and opcert. Annotate it first so it is kept,
for example `helm.sh/resource-policy: keep` for Helm or
`kustomize.toolkit.fluxcd.io/prune: disabled` for Flux.

## Pacing pod template rollouts

Pod template changes are paced within a network and namespace: relays roll one
at a time, and block producers wait for relays and other block producers. This
covers a new operator release that renders a different template and a spec edit
that changes it. A node's changed template is held while a DingoNode it waits
for is mid-rollout, meaning its
StatefulSet reports an update revision that is not yet current, or a generation
its controller has not observed. A node that is merely unready, with no rollout
under way, does not hold the others. While a template is held the node reports
`PodTemplateUpdatePending=True` (reason `WaitingForPeerRollout`, naming the
node it waits on) and is rechecked every 30 seconds; Services, policies,
ConfigMaps and replica changes still apply. Networks proceed independently, and
a new StatefulSet is never held. A rollout that has held another node for an
hour is ignored, so a node that cannot become Ready does not block its network.
The hour is counted per rollout, in operator memory: a new rollout of the same
node is a new wait, and an operator restart starts every wait from zero.
A change that carries new key material (a rotation) is not paced. Relays roll
before block producers: a relay waits only on other relays, never on a block
producer, and a block producer also waits, for at most an hour, for a relay
whose changed template is not applied yet. That hour starts once no other
relay's rollout is holding the block producer.

## Installation

Install the operator via its Helm chart (published to GHCR as an OCI artifact):

```sh
helm install dingo-operator \
  oci://ghcr.io/blinklabs-io/helm-charts/charts/dingo-operator \
  --namespace dingo-operator --create-namespace
```

The chart installs the `DingoNode` and `DingoClient` CRDs, the operator
Deployment, RBAC, and (optionally) a PodMonitor. See the chart in
[blinklabs-io/helm-charts](https://github.com/blinklabs-io/helm-charts).

The operator reads block-producer Secrets (the keys Secret, a signing agent's
client certificate and control client certificate, a Bursa signer's mTLS
credentials), and any Secret named by `apis.barkTLS` as a `caBundle`, with an
uncached `get`
and keeps no cluster-wide Secret cache or informer. The chart grants that `get`
only in the release namespace by default, or in the namespaces listed in
`rbac.keySecretsNamespaces` when that is set. By default a newly delivered key
bundle is therefore picked up on the next periodic reconcile, up to two
minutes later. Pass `--key-namespaces` (comma-separated) to apply it at once:
the operator then watches Secret metadata in those namespaces only, and enqueues
the `DingoNode`s that reference a changed Secret. It drops annotations and
managed fields from that metadata, since client-side `kubectl apply` keeps the
whole Secret in an annotation, so no key material enters its cache. The watch
still needs `list` and `watch` on Secrets in each namespace, and
Kubernetes RBAC cannot restrict `list` to metadata or to named Secrets. Leave
the flag unset where the operator's Secret access is limited to named Secrets.

### Secret RBAC

The chart's Secret access is a namespaced Role per listed namespace. Each value
below is a chart value under `rbac`:

| Value | Grants | Needed for |
| --- | --- | --- |
| `keySecretsNamespaces` | `get` on Secrets in each listed namespace. Empty means the release namespace only. List every namespace that holds a block-producer `DingoNode`. | Any block producer, and `apis.barkTLS` with a CA bundle in a Secret |
| `readSecretNames` | Limits `get` to the named Secrets plus `keySecretNames`, instead of every Secret in those namespaces. List each Secret the operator reads: the `keys.secretRef` and every `pools[].keys.secretRef` of each block-producer `DingoNode` in the namespace; with a signing agent, its `clientCertSecretRef` and `controlClientCertSecretRef`; and with a cold signer, the Bursa `mtlsSecretRef` or the `secretRef` of a `secret` signer; and with `apis.barkTLS`, each `caBundle.secretName`, which the operator reads to validate the bundle before it rolls pods, whether one CA sets a bundle or both. A Secret not listed is refused at its first read. | Optional hardening, any mode |
| `keySecretsUpdate` with `keySecretNames` | `update` on the Secrets named in `keySecretNames`, in each listed namespace. List the `keys.secretRef` of each `rotation.mode: Auto` node. Rendering fails if `keySecretNames` is empty. | `rotation.mode: Auto`, where the operator writes the new opcert to the keys Secret, and for a local KES key also `kes.skey` and, with a Bursa signer, `kes.pending.skey`. A signing agent keeps the KES key, so only the opcert is written. Leave off for `MonitorOnly` and `Assisted`, which only read it. |
| `watchKeySecrets` | Adds `list` and `watch` on every Secret in each listed namespace and passes `--key-namespaces`, so a delivered key bundle applies at once. Cannot be combined with `readSecretNames`. Needs an operator image that supports `--key-namespaces`. | Optional, any mode |

## Quick start

Create a namespace and a relay:

```sh
kubectl create namespace cardano
kubectl apply -f config/samples/dingo_v1alpha1_dingonode_relay.yaml
kubectl get dn -n cardano
```

For a block producer, first create a Secret with your pool credentials in
cardano-cli text-envelope form, set `spec.blockProducer.poolId` in the sample,
then apply it:

```sh
kubectl create secret generic producer-pool-keys -n cardano \
  --from-file=vrf.skey --from-file=kes.skey --from-file=opcert.cert
# On a Leios network, optionally add --from-file=vote.skey
kubectl apply -f config/samples/dingo_v1alpha1_dingonode_blockproducer.yaml
```

## `DingoNode` at a glance

```yaml
apiVersion: dingo.blinklabs.io/v1alpha1
kind: DingoNode
spec:
  role: blockProducer          # relay | blockProducer
  network: mainnet
  storageMode: core
  mithril: { enabled: true }
  historyExpiry: { enabled: false }  # see "History expiry"
  topology:
    relayRefs: [relay]
    externalRelays:
      - { address: relay.example.com, port: 3001, valency: 1, trustable: true }
  relayService:
    ingressFrom:
      - namespaceSelector:
          matchLabels:
            kubernetes.io/metadata.name: relay-edge
        podSelector:
          matchLabels:
            app: cardano-relay
  blockProducer:
    poolId: <pool id, bech32 or hex>
    keys: { secretRef: producer-pool-keys }
    rotation: { mode: MonitorOnly, renewBeforePeriods: 8 }
    ha: { strategy: SingleActive }
```

See [docs/design.md](docs/design.md) for the design summary, key rotation,
cold signers, and the HA model.

Named networks are `mainnet`, `preprod`, `preview`, `devnet`, `musashi` and
`dijkstra`. Mithril bootstrap defaults on only where Dingo has a built-in
aggregator (`mainnet`, `preprod` and `preview`). Set `mithril.aggregatorUrl` to
use another aggregator; an explicit `mithril.enabled: false` always disables
bootstrap.

For a node syncing without Mithril, `topology.peerSnapshotRef` can name a
ConfigMap in the same namespace containing `peer-snapshot.json`. The operator
copies that file beside the rendered `topology.json`, includes its relative
path in the topology, and rolls the pod when the snapshot changes. While the
ConfigMap or its key is missing, nothing rolls: the node keeps running, its KES
status keeps updating, and `Degraded` reports `PeerSnapshotUnavailable`.

## Development

```sh
make manifests generate   # regenerate CRDs, RBAC, deepcopy
make build                # build the operator binary
make test                 # run tests (uses envtest)
make lint                 # golangci-lint + nilaway + modernize
make run                  # run the operator against the current kubecontext
```

Requires Go 1.26.10+. A local Cardano devnet for end-to-end testing lives in the
[Dingo repo](https://github.com/blinklabs-io/dingo) under
`internal/test/devnet/`. Coding and review standards are in
[AGENTS.md](AGENTS.md).

## License

Apache-2.0. See [LICENSE](LICENSE).

## Storage operations

Increase `spec.persistence.size` to grow existing node data volumes:

```yaml
spec:
  persistence:
    size: 120Gi
```

The operator patches data PVC requests without replacing the StatefulSet, pods,
PVCs, or bound volumes. The StorageClass and provisioner must support expansion.
Kubernetes and the CSI driver control block-device and filesystem resizing; some
drivers require a pod restart. The operator does not restart a producer to finish
resizing.

`StorageReady` reports capacity independently of pod readiness:

| Reason | Meaning |
| --- | --- |
| `VolumesReady` | Existing data claims have their requested capacity. |
| `ClaimsPending` | An active replica's data claim has not appeared yet. |
| `ExpansionPending` | Capacity or filesystem resizing is pending. |
| `VolumeResizeFailed` | A claim could not be read or expanded; the condition carries the API error. |

Inspect the condition and PVC events when expansion is refused. Unsupported
StorageClasses are not replaced. Decreasing the spec never shrinks existing
volumes; reducing capacity requires a separate data migration.

New StatefulSets name their data claim template `dingo-data`, so claims are
`dingo-data-<name>-<ordinal>`, matching the dingo Helm chart. A DingoNode named
after the chart's StatefulSet adopts its existing claims once that StatefulSet
is removed; the chart names it after the release when the release name contains
`dingo`, and `<release>-dingo` otherwise. Moving a chart release this way needs
no takeover: uninstall the release, which keeps the claims because Helm does not
own them, then create the DingoNode. The node is down between the two steps.
A keys Secret the chart generated is deleted at uninstall, so back up the keys
and provision the Secret outside the release first.

To avoid that gap, a DingoNode can instead take over a running chart
StatefulSet of the same name and namespace: the existing object becomes the
DingoNode's controlled StatefulSet and its pod template is replaced with the
operator's, keeping the `dingo-data` claim template. Replacing the template
rolls the pod once. The Services switch to the operator's selector when the
takeover is applied, so a chart pod that has not rolled yet receives no Service
traffic until it rolls; uninstalling the release before creating the DingoNode,
described above, avoids the takeover. Order matters:

1. Add the `helm.sh/resource-policy: keep` annotation to the StatefulSet
   through a `helm upgrade` of the release, not by annotating the live object.
   Helm uninstall reads the annotation from the stored release manifest, so an
   annotation added only to the live object does not stop the deletion.
2. Confirm the annotation appears on the StatefulSet in
   `helm get manifest <release>`.
3. Uninstall the release, and confirm the StatefulSet still exists.
4. Create the DingoNode.

If the DingoNode comes first and the release is uninstalled without `keep`,
Helm deletes the StatefulSet. A block producer is not refused as a duplicate of
its own adopted StatefulSet, but a keys Secret the chart generated is deleted
at uninstall unless the same annotation is on it in the release manifest. Before
the handoff, either confirm that annotation in `helm get manifest`, or back up
the keys and provision the Secret outside the release.

Adoption needs the StatefulSet's immutable selector to match the pod labels the
operator renders: `app.kubernetes.io/name: dingo`, `app.kubernetes.io/instance`
equal to the DingoNode name, `cardano_network` equal to `spec.network`, and
`cardano_service: dingo`. The chart's `instance` label is the release name, so
a release whose StatefulSet is named `<release>-dingo` does not match a
DingoNode of that name. Check this before creating the DingoNode. When the
selector does not match, the operator refuses the StatefulSet before writing
any Service: the Services and the StatefulSet stay as they were, the chart's pod
keeps serving, and each reconcile fails with a selector error until the
mismatch is resolved. The DingoNode reports it as `Ready=False` and
`Degraded=True` with reason `StatefulSetSelectorMismatch`. Claim templates are
immutable, so a StatefulSet created by an earlier operator version keeps its
`data` template and `data-<name>-<ordinal>` claims. When the operator creates a
StatefulSet for a node whose retained claims exist, it uses their template name,
preferring `dingo-data` when both are present. Only claims labelled with the
node's `cardano_network` count. Kubernetes reuses a claim by name alone, so the
operator refuses to create the StatefulSet while a claim under the template name
it would use belongs to another network or has no network label.

Claims are retained when replicas scale down or a DingoNode is deleted. Retained
ordinals are included in later size reconciliations. PVCs do not acquire a
DingoNode owner reference, so deleting a node does not garbage-collect its chain
database. Provisioner reclaim policies still apply to explicit PVC deletion.

StatefulSet claim templates remain immutable at their original size. A new
ordinal on an existing StatefulSet initially requests that template size; the
operator expands its claim on a subsequent reconciliation. Reconciliation polls
every two minutes. Plan replica increases with this asynchronous delay in mind.

### Bootstrap from an existing volume (CSI cloning)

Set `spec.persistence.cloneFrom` to bootstrap new data volumes from an
already-synced data claim instead of a full sync. The operator uses standard
Kubernetes CSI volume cloning (`dataSource` of kind `PersistentVolumeClaim` in
the same namespace), so it works on any CSI driver that supports cloning, for
example GKE's persistent disk driver. Unset, the node bootstraps as before.

```yaml
spec:
  persistence:
    size: 120Gi
    cloneFrom:
      claimName: dingo-data-relay-a-0
```

For each ordinal that has no data claim, the operator creates the claim with
the clone `dataSource` before the StatefulSet can create an empty one. It never
changes an existing claim and never writes to the source. The clone uses the
source's storage class, so `persistence.storageClass` must be unset or equal to
it. The `dingo.blinklabs.io/cloned-from` annotation marks a cloned claim.

The source must be a Bound filesystem claim in the node's namespace and:

- carry the same `cardano_network` and `dingo.blinklabs.io/storage-mode`
  labels as this node's claims. Claims the operator creates carry both; label an
  older claim by hand once you know its network and storage mode;
- have a capacity no larger than `persistence.size`;
- be a volume of the CSI driver its storage class names, with the class and
  volume readable by the operator. A provisioner that is not a CSI driver (the
  rancher local-path class, the k3s default, for one) ignores a clone source
  and binds an empty volume, so such a source is refused;
- sit where a pod of this node can reach it: if `spec.nodeSelector` fixes a
  label that every term of the source volume's node affinity rules out (`In`
  without the value, `NotIn` with it, or `DoesNotExist`), the clone could not be
  placed in the source's zone and is refused;
- not be one of this node's own data claims: the StatefulSet starts its lower
  ordinals first, so the source would be mounted again before its clone is
  taken. Clone a new replica from a claim of another, stopped DingoNode;
- not be mounted by a running pod.

The last rule is the consistency guarantee. A clone of a volume that is being
written is only crash-consistent, so the operator refuses it instead of
copying it. It does not scale the source down: stop the node that uses the
source (for example `spec.replicas: 0`) before cloning, and start it again once
the clones are Bound. The source is never changed, so nothing needs recovering.

The `DataCloneReady` condition reports the outcome. While a source is refused
the StatefulSet is held at the ordinals that already have a claim, so no pod
starts a full resync on an empty claim. Reasons: `SourceNotFound`,
`SourceNotBound`, `SourceIncompatible`, `StorageClassMismatch`,
`TargetTooSmall`, `StorageClassNotFound`, `SourceVolumeNotFound`,
`CloningUnsupported`, `ZoneMismatch`, `SourceIsOwnClaim`, `SourceInUse`, `ClonePending` (claims
created, waiting to bind; a `WaitForFirstConsumer` class binds once a pod is
scheduled), `CloneProvisioningFailed` (a claim is Pending and the driver
reported `ProvisioningFailed` on it; the condition carries the message, for
example a driver without clone support or a clone in another zone than the
source), `CloneLost` (a cloned claim is `Lost`: its volume was deleted after it
bound; the claim is not replaced), `NoReplicas` (status `Unknown`: with
`spec.replicas: 0` no claim is missing and the source is not checked), `Cloned`
and `ClaimsExist`. Once a claim exists the source is no
longer checked, and a failed claim is reported but never replaced.

Only the data claim is cloned. For classical block producers, KES, VRF and
opcert material is mounted from Secrets and memory-backed volumes, never stored
on the data volume, so a clone carries no signing credentials and does not make
a node a block producer. A post-quantum block producer persists its evolved
`kes.skey` under `/data/.pq-kes` on the data volume (and leaves that directory
behind if switched back to classical keys), so do not clone a post-quantum
block producer's data claim into another node; clone from a relay claim
instead. Cloned data from a source that never finished its own Mithril
bootstrap resumes it.

Whether a CSI driver implements cloning, and the exact zone its clone lands
in, are known only to the driver: the operator reports them through
`CloneProvisioningFailed` once the driver fails, and the claim stays Pending
until the cause is fixed. The operator needs
`create` on `persistentvolumeclaims`, `get` on `persistentvolumes` and
`storageclasses`, and `get` and `list` on `events`; the Helm chart's RBAC must
grant them.

### Data volume permissions

Pods run with `securityContext.fsGroup`, so the kubelet makes the data volume
root (`/data`) group-writable and setgid. Dingo refuses a group- or
other-writable ancestor without the sticky bit, because another member of the
group could rename entries under it. The first init container,
`data-volume-sticky-bit`, therefore runs `chmod +t /data` when the bit is not
already set. The kubelet's fsGroup permission change keeps the bit. On an
adopted volume it also gives every entry the runtime user does not own to that
user and the fsGroup, so a migration can rename a temporary file over it;
entries the runtime user already owns are not touched. When
`spec.podSecurityContext` sets no `runAsUser`, the owner is unknown and this
step is skipped. It runs in the node's Dingo image, so a custom image must
provide `/bin/sh`, `chmod`, `find` and `chown`, as the `mithril-sync` and key
preparation init containers already require.

The volume root is usually owned by root, so this container runs as UID 0 with
`CAP_FOWNER`, plus `CAP_CHOWN` and `CAP_DAC_OVERRIDE` when it changes
ownership: every other capability is dropped, the root filesystem is read-only
and privilege escalation is disabled. The pod therefore needs a namespace that
admits the `baseline` Pod Security Standard (`privileged` with
`spec.hostNetwork`); `restricted` refuses a root container.

Dingo's UNIX socket is at `/ipc/dingo/dingo.socket` (`DINGO_SOCKET_PATH`), not
in the `/ipc` volume root. That root is an `emptyDir` writable by every user,
and Dingo v0.94.0 and later refuse a socket parent that group or other can
write. The `ipc-socket-dir` init container creates `/ipc/dingo` with mode 0755
as the pod's user, non-root with every capability dropped, using `/bin/sh`,
`mkdir` and `chmod` from the node's image. A `DINGO_SOCKET_PATH` set in
`spec.environment` replaces this path; its parent directory must likewise not
be writable by group or other.

### Sizing and health

Size for growth and bootstrap peak usage. Mithril bootstrap can temporarily hold
both compressed archives and extracted chain data. API storage mode builds more
indexes and needs its own capacity and resource budget. Set CPU and memory
requests for scheduling, and leave memory headroom for replay and epoch changes.

Check `Ready`, `StorageReady`, and `LedgerPipelineHealthy` together. A healthy
process or open API listener does not prove the node has caught up to its peers.
`LedgerPipelineHealthy` is also False, with reason `TipNotAdvancing`, when the
node's tip slot has not changed for longer than the operator's
`--tip-stall-threshold` flag (default `10m`; `0` disables the check). On a
network whose blocks can be more than that apart, raise or disable it.

It is also False, with reason `ChainDiverged`, when a block producer's Dingo
has refused to forge on a chain it judged diverged from the network's. The
operator reads the `primary_tip_hash_diverged` and
`applied_tip_not_primary_ancestor` reasons of
`dingo_forge_stale_tip_skip_total`, which Dingo counts only at the node's own
leader slots, and reports the condition for six hours after the last increase.
Relays never forge and never report it, and a Dingo without that counter is
unaffected. `ChainDiverged` ranks below `LedgerPipelineHalted` and
`LedgerPipelineStuck` and above `PeerHeightGap` and `TipNotAdvancing`.

When only the `peer_height_gap` reason rises, the condition is False with
reason `PeerHeightGap` instead: an upstream is at least K blocks ahead of the
applied tip, which is lag on the same chain or a fork and not proof of
divergence. It is held and cleared like `ChainDiverged` and ranks between
`ChainDiverged` and `TipNotAdvancing`.

### History expiry

`historyExpiry.enabled` runs Dingo's local history expiry (Dingo v0.95.0 or
later). Blocks older than the ledger's stability window lose their bodies; the
node keeps its ledger state, block indexes, metadata, unspent outputs and the
blocks inside the window, so it validates, follows the chain and forges as
before on a fraction of a full-history volume. Mainnet savings have not been
measured yet. `historyExpiry.frequency` sets how often Dingo scans (default
one hour).

```yaml
spec:
  role: relay
  historyExpiry: { enabled: true }
  mithril: { forceResync: true }   # only when the volume already has data
```

- The node can no longer serve the expired blocks. A peer that fetches them
  gets NoBlocks, so a public relay with expiry does not help peers syncing
  from far behind the tip. Producers and relays that follow the tip are
  unaffected.
- The operator passes the setting to the Mithril bootstrap as well as to the
  node, so a fresh volume bootstraps ready for expiry. Set it here rather than
  in `spec.environment`. On Dingo v0.95.0 and later the operator rejects
  `DINGO_HISTORY_EXPIRY_*` there, and the same names under the `CARDANO_HISTORYEXPIRY_` prefix, unless they
  match this field.
- Turning it on for a node that already has data needs a resync: Dingo
  refuses expiry over the immutable chunk files every node without expiry
  writes. Set `mithril.forceResync: true` in the same change. The wipe runs
  in the Mithril init container, so it needs Mithril enabled; without Mithril,
  start the node on an empty volume instead. To wipe again later, set
  `forceResync` to `false`, wait until a pod has restarted with it `false`,
  then set it back to `true`.
- It is one-way per volume: Dingo records the setting on the volume and keeps
  it. Setting `enabled` back to `false` leaves expiry running; only a resync
  (`mithril.forceResync`) turns it off.
- Size `persistence.size` for the Mithril bootstrap peak as before.

### Termination and connection draining

Kubernetes sends SIGTERM as it starts removing a pod from Service endpoints,
and Dingo closes its listeners on SIGTERM, so connections still routed to the
pod in that window are refused. `spec.drainDelaySeconds` adds a native
`preStop` sleep to the Dingo container so SIGTERM arrives after proxies have
stopped selecting the pod.

A relay waits 15 seconds by default, as long as that leaves Dingo a 30 second
shutdown budget inside `terminationGracePeriodSeconds` (default 60) and
`spec.environment` does not set `CARDANO_SHUTDOWN_TIMEOUT`. A block producer
does not wait by default, because the delay postpones the forging pod's
shutdown. The delay counts against `terminationGracePeriodSeconds`:
`CARDANO_SHUTDOWN_TIMEOUT` shrinks by the same amount, so a relay at the
default grace period gets 35 seconds instead of 50, and the CRD rejects a value
less than 10 seconds below the grace period. On Kubernetes 1.30 or newer,
upgrading the operator rolls relays once to add the hook.

The sleep action needs Kubernetes 1.30 or newer. An older API server drops it
and keeps an empty `preStop` handler that every new pod fails validation on, so
the operator reads the server version at startup and, below 1.30, renders no
hook and ignores `drainDelaySeconds`.

## API and Service exposure

Configure API ports once; the operator uses them for Dingo's listener environment,
container ports, Services, and NetworkPolicy. Zero disables a listener. Use an
image supporting the selected APIs (the six-listener configuration below targets
Dingo 0.83.0 or later). API mode needs more storage and memory than core mode.
Midnight also enables its indexer; custom networks need their Midnight parameters
in the environment, while supported named networks use Dingo's defaults.
`apis.mcp` serves Dingo's Model Context Protocol server (Dingo 0.92.4 or later; earlier releases refuse a non-loopback MCP bind).
The operator binds it on all interfaces, where Dingo's own default is loopback.
It runs in either storage mode and admits the same peers as the other API ports, set by `apis.ingressFrom`.

```yaml
spec:
  role: relay
  network: preview
  image:
    tag: "0.83.0"
  storageMode: api
  mithril:
    enabled: false
  apis:
    utxorpc: 9090
    blockfrost: 3000
    mesh: 8080
    kupo: 1442
    bark: 3003
    midnight: 50051
    ingressFrom:
      - namespaceSelector:
          matchLabels:
            kubernetes.io/metadata.name: api-gateway
        podSelector:
          matchLabels:
            app: gateway
```

The operator creates these stable Services:

| Service | Ports | Exposure |
| --- | --- | --- |
| `<name>-relay` | P2P only | ClusterIP by default; configurable NodePort or LoadBalancer. |
| `<name>-private` | NtC and enabled APIs | ClusterIP only. |
| `<name>-metrics` | Prometheus metrics only | ClusterIP only. |
| `<name>` | Existing relay, NtC, metrics, and enabled API ports | ClusterIP compatibility endpoint. |
| `<name>-headless` | Internal per-pod discovery | Headless; includes unready pods for peering. |

API clients should use `<name>-private`; the headless Service publishes unready
pods and is intended for peer discovery. `spec.relayService.type` can publish P2P
without also publishing APIs or metrics. It also accepts annotations,
externalTrafficPolicy, loadBalancerSourceRanges, nodePort, and hostPort. HostPort
requires CNI support and sufficient hosts for replicas. Keep the original
ClusterIP endpoint while migrating existing clients to the tiered Services.

A hostPort DNATs inbound traffic to the container port, and depending on the
CNI's masquerade configuration the pod's outbound traffic can leave from
another source port, so a topology peer's connection can be remapped and no
longer match the peer's address and port. Set `spec.hostNetwork: true` on a
relay to run it in the host network namespace instead: it listens on
`relayService.port` on the host and dials out from that port with no NAT. The
pod uses `dnsPolicy: ClusterFirstWithHostNet`. `relayService.hostPort` must be
unset or equal `relayService.port`, and a block producer is rejected.

A host-network pod needs a namespace that admits the `privileged` Pod Security
Standard. The node-to-client, metrics, API and (when the image supports health
probes) health ports also bind on the host, and the node-to-client loopback
listener is the host's loopback, shared with every host process and
host-network pod. Kubernetes defaults each container port of a host-network pod
to a hostPort, so the scheduler places at most one such pod per host and a
second replica stays Pending; it does not check ports a host process outside
Kubernetes already uses. Kubernetes leaves NetworkPolicy for host-network pods
undefined and most plugins treat their traffic as node traffic, so the
operator's policy cannot be relied on to restrict them; restrict access at the
host firewall. NetworkPolicy always admits traffic from a pod's own node, so
keep a host-network relay off its block producer's host with `spec.affinity`. A
block producer admits the relays in its `topology.relayRefs` by pod selector,
which may not match a host-network pod, so add the address of every host the
relay can run on to the producer's `relayService.ingressFrom`, or pin the relay
to its hosts with `spec.nodeSelector` or `spec.affinity`. The default is the
pod network.

`spec.podLabels` adds labels to the pod template only (not to selectors,
Services or other objects), for example the alias, azs and group labels a
PodMonitor reads from a node moved from the dingo Helm chart. The managed
PodMonitor copies them onto the node's metrics. Keys under
`app.kubernetes.io/` and `dingo.blinklabs.io/`, and `cardano_network` and
`cardano_service`, belong to the operator and are rejected.

The Mithril bootstrap takes the `spec.environment` settings it shares with the
node: storage mode and storage plugins (`DINGO_PLUGINS_STORAGE_*`), history
expiry, the Mithril client, delegator inactivity, database and ledger rule
tuning, logging, tracing, `OTEL_*` and the metrics bind address. It does not
take other keys, `spec.env` or `spec.volumeMounts`, so a storage plugin that
needs credentials or files from those cannot bootstrap; set
`mithril.enabled: false` for it. Delegator inactivity makes a Mithril bootstrap
fail.

`spec.env` adds environment variables read from a Secret, a ConfigMap or the
downward API, for values that should not sit in the DingoNode in plain text,
such as object store credentials for the S3 blob store and snapshot uploads
(Dingo reads `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` through the AWS
default credential chain), database passwords and API tokens. Each entry must
set exactly one `valueFrom` source; plain values stay in `spec.environment`. A
name also in `spec.environment` is rejected, as is any name the operator sets
or reads, because it cannot see a value kept in a Secret: everything under
`CARDANO_` (Dingo reads every setting under that prefix as well), the managed
ports, storage and run mode, API ports, hosts and TLS settings, pool and signing
agent keys, the vote key and history expiry, among others. The error names the
variable. The exceptions are `SHELLEY_KES_AGENT_CA_FILE`, `_PROFILE` and
`_SHARED`, with or without `CARDANO_`, on a single-pool node with
`spec.blockProducer.signingAgent`. A Blockfrost auth token supplied here counts as set, so on Dingo
0.86.0 through 0.92.3 Blockfrost keeps its loopback host. Kubernetes resolves
the references when the pod starts, so a changed Secret takes effect on the
next restart. The Mithril bootstrap does not receive these variables.

```yaml
spec:
  env:
    - name: AWS_ACCESS_KEY_ID
      valueFrom:
        secretKeyRef:
          name: archive-object-store
          key: access-key
    - name: AWS_SECRET_ACCESS_KEY
      valueFrom:
        secretKeyRef:
          name: archive-object-store
          key: secret-key
```

`spec.volumes` and `spec.volumeMounts` add volumes to the pod and mount them in
the node container, for files Dingo or its plugins read: TLS pairs for the API
plugins, plugin configuration, cloud credentials and workload identity tokens.
Only the node container mounts them; the key staging containers and the
Mithril bootstrap do not. The checks keep them apart from what the operator
manages:

- A volume sets exactly one of `secret`, `configMap`, `emptyDir`, `projected`,
  `downwardAPI`, `persistentVolumeClaim`, `csi` or `ephemeral`, the volume types
  the restricted Pod Security Standard admits. `hostPath` and every other type
  are rejected.
- A volume name the operator uses is rejected: `dingo-data`, `data`, `tmp`,
  `ipc`, `topology`, `cardano-config`, `dingo-pools-config`,
  `signing-agent-tls`, `api-tls`, `bark-tls`, `bark-client-ca`, and
  `block-producer-keys` and every name under `block-producer-keys-`. So is a
  name listed twice.
- A Secret the node must only receive through the operator is rejected, as a
  volume, a `projected` source, and a CSI `nodePublishSecretRef`: the
  block-producer keys Secret of the
  node or of any of its pools, the cold signer's `secretRef` and
  `mtlsSecretRef`, the signing agent's `controlClientCertSecretRef`, and the
  operator's Bark client certificate. So are the ConfigMaps the operator writes
  for the node (`<name>-topology`, `<name>-pools`, `<name>-keys-approval` and
  `<name>-bark-client-ca`).
- A mount names a volume in `spec.volumes`, so it never reaches an operator
  volume. Its `mountPath` is a clean absolute path other than `/`, used once,
  that neither equals, contains nor sits under a path the operator mounts
  (`/data`, `/tmp`, `/ipc`, `/config`, `/cardano-config`, `/keys`,
  `/etc/dingo/dingo.yaml`, `/var/run/dingo-keys-source`,
  `/var/run/dingo-keys-approval`, `/var/run/dingo-signing-agent-tls`,
  `/var/run/dingo-api-tls`, `/var/run/dingo-bark-tls`,
  `/var/run/dingo-bark-client-ca`) or a path of the Dingo image (`/bin`, `/sbin`,
  `/lib`, `/lib64`, `/usr`, `/opt/cardano`, `/proc`, `/sys`). Paths compare by
  segment: `/etc/dingo/plugin.yaml` and `/database` are accepted, `/etc/dingo`
  and `/data/db` are not.
- Dingo reads `~/.dingo/dingo.yaml` ahead of `/etc/dingo/dingo.yaml`, so a file
  there would replace the operator's pool list. Mounts are kept clear of it
  for every `HOME` the node can run with: `/nonexistent` (the image's dingo
  user), `/` (a uid with no passwd entry) and a `HOME` set in
  `spec.environment`. A `HOME` in `spec.env`, or one in `spec.environment`
  using `$(...)` variable expansion, hides that path and is rejected while
  `spec.volumeMounts` is set.
- `subPathExpr`, an absolute `subPath` or one that leaves the volume,
  `mountPropagation` other than `None`, `recursiveReadOnly` without
  `readOnly`, the alpha `bindMountOptions`, and the feature-gated
  `clusterTrustBundle` and `podCertificate` projected sources are rejected.

The checks see one DingoNode, so a volume can mount any other Secret in the
namespace, including one another node forges from: grant write access to
DingoNodes as you would read access to Secrets.

The container's root filesystem is read-only, so a writable volume
(`emptyDir`, `ephemeral` or a claim) is the place for anything a plugin
writes. Secret, ConfigMap and projected volumes update in place, but the
operator does not watch them, so a file Dingo reads only at startup changes on
the next restart.

`spec.serviceAccountAnnotations` sets the annotations of the node's
ServiceAccount, for example `iam.gke.io/gcp-service-account` or
`eks.amazonaws.com/role-arn` to bind it to a cloud identity. The operator sets
exactly these: an annotation removed from the spec is removed from the
ServiceAccount, and so is one added to the ServiceAccount by hand, including on
the first reconcile after upgrading to an operator with this field. Keys must be
valid annotation keys; keys under `dingo.blinklabs.io/` are rejected. The
ServiceAccount keeps `automountServiceAccountToken: false`, so a workload that
needs a ServiceAccount token mounts one with a `projected`
`serviceAccountToken` source.

```yaml
spec:
  serviceAccountAnnotations:
    iam.gke.io/gcp-service-account: dingo@my-project.iam.gserviceaccount.com
  volumes:
    - name: mesh-tls
      secret:
        secretName: mesh-tls
  volumeMounts:
    - name: mesh-tls
      mountPath: /var/run/mesh-tls
      readOnly: true
```

The managed NetworkPolicy admits only enabled API ports. `apis.ingressFrom` uses
standard NetworkPolicy peers; each peer's namespace and pod selectors are ANDed.
With no explicit peers, API clients must carry `dingo.blinklabs.io/api=allowed` on
their pod and, for cross-namespace access, their namespace too. This grants no
Bark, NtC or metrics access. Existing NtC and metrics opt-ins remain separate.

Bark carries node management services (snapshot, restore, truncate, stop,
restart, events) next to ArchiveService and is meant to stay private, so it has
its own grant: `apis.barkIngressFrom`, or with no explicit peers
`dingo.blinklabs.io/bark=allowed` on the client pod (and namespace, across
namespaces). The API grant never opens Bark. To offer ArchiveService more
widely, put a proxy in front that forwards only ArchiveService. Network
isolation requires a CNI that enforces NetworkPolicy; APIs still need application
authentication or an authenticated gateway where appropriate.

`apis.barkTLS` serves Bark over TLS and admits callers of its management
services by verified client certificate. It needs Dingo v0.104.0 or later. An
older image, or one whose version the operator cannot tell, is refused as
`InvalidSpec`, because it would serve those services to anonymous callers: set
`spec.image.capabilityVersion` on a digest-pinned image. A `DingoClient`
authorizes one client certificate, by common name or fingerprint, on the nodes
it selects:

```yaml
apiVersion: dingo.blinklabs.io/v1alpha1
kind: DingoNode
metadata:
  name: relay
spec:
  role: relay
  network: preview
  image:
    tag: "0.104.0"
  apis:
    bark: 3003
    barkTLS:
      clusterCA:
        issuerRef:
          name: cluster-ca
        caBundle:
          configMapName: cluster-ca
      clientsCA:
        caBundle:
          configMapName: clients-ca
      lifecycleEnabled: true
---
apiVersion: dingo.blinklabs.io/v1alpha1
kind: DingoClient
metadata:
  name: admin
spec:
  nodeRefs: [relay]
  services: [database, lifecycle]
  certManager:
    secretName: admin-bark-tls
    issuerRef:
      name: clients-ca
```

`issuerRef` needs cert-manager installed before the operator starts; without it,
set `serverSecretRef` to a TLS Secret. The operator validates every `caBundle`,
in a ConfigMap or a Secret, and holds the pod template while one is missing or
is not made of certificates alone. Dingo reloads a renewed certificate or CA
bundle in place, but a `DingoClient` change rolls the pods it selects.

`lifecycleEnabled` and `eventPublishEnabled` require a `caBundle`: without one,
Bark serves every enabled service to anonymous callers.

A `DingoClient` without a `commonName` or fingerprints authorizes
`<namespace>/<name>`, here `<namespace>/admin`. Common names are at most 64
characters, so set `commonName` when that is longer. A certificate from either
CA is authorized by its common name alone, so all nodes that trust the same
client CA, in any namespace, share one space of common names, which includes
each node's `operatorClient.commonName` (`system:dingo-operator` by default).
Keep names unique across them, and trust the clients CA not to issue the
operator's. A `DingoClient` that takes the operator's common name on any
`DingoNode` of its namespace is refused with `OperatorCommonNameConflict`, and
its `Certificate` is removed. See
[docs/design.md](docs/design.md#bark-tls-and-dingoclient-specapisbarktls).

`relayService.ingressFrom` uses the same standard NetworkPolicy peer shape for
the node-to-node listener. On a block producer, these peers are admitted in
addition to same-namespace nodes named by `topology.relayRefs`, so
cross-namespace relays, external source ranges, and traffic through a host or
node port can be granted explicitly. With no entries, block producers admit only
their `relayRefs`, while relays retain unrestricted node-to-node ingress.

Legacy `DINGO_UTXORPC_PORT`, `DINGO_BLOCKFROST_PORT`, and `DINGO_MESH_PORT`
environment settings, canonical `DINGO_PLUGINS_API_*_CONFIG_PORT` settings, and
Bark/Midnight port variables also drive Service and policy ports when `spec.apis`
is omitted. When `spec.apis` is present, contradictory environment overrides,
port collisions and loopback binding are rejected before resources change.
`CARDANO_PORT`, `CARDANO_PRIVATE_PORT`, `CARDANO_METRICS_PORT` and
`DINGO_HEALTH_PORT` in `spec.environment` are rejected unless they equal the
operator's ports (relay `relayService.port`, default 3001; 3002, 12798, 12799);
container ports, Services, NetworkPolicy and topology dialing use those ports.
Set `relayService.port` to run the relay on another port, for example 3010 to
match a node previously deployed with the dingo Helm chart: it becomes the
container port, the port of every Service that publishes P2P, the NetworkPolicy
port, the readiness-probe port of images without the health listener, and
`CARDANO_PORT` (which is left unset at the default). A node that lists this one in `topology.relayRefs` dials the port
in this node's pod template, which follows `relayService.port`. Peers move to a
new port when the template changes: as soon as this node is reconciled, or, for
a block producer whose template is held, only when the hold is released.

A `topology.relayRefs` entry that names a DingoNode is listed once per pod,
as `<name>-<ordinal>.<name>-headless`, so every pod of a referenced node is a
peer rather than the one address its headless name resolves to. The count is
the node's replicas as the operator runs them (a key-file block producer is
always one pod); a node scaled to zero keeps its headless name.
Publish the relay elsewhere with `relayService.hostPort` (the container's host
port) or `relayService.nodePort` on a NodePort or
LoadBalancer Service.
Core storage mode is rejected only when Blockfrost, Kupo, Mesh or Midnight is
enabled; UTxO RPC, MCP and Bark run in either mode, so a core-mode archive node can
serve Bark. Kupo uses
`DINGO_PLUGINS_API_KUPO_CONFIG_PORT`.

Set `apis.utxorpcTLSSecretRef` to mount `tls.crt` and `tls.key` from an existing
TLS Secret for UTxORPC. The operator projects only those two files read-only and
sets their paths; certificate/key bytes never enter environment variables.

Storage expansion is asynchronous as described above. API pod readiness still
reports ledger health, rather than merely testing whether a TCP listener opened.

Mithril bootstrap uses the same effective storage mode as the serving container,
including a `DINGO_STORAGE_MODE` environment override. For API nodes, this lets
Dingo backfill historical API metadata before the serving container starts.
Downloading a snapshot alone does not mean an API node is ready: allow the
history backfill to finish, then verify ledger freshness and queries for both
historical and recent data. An interrupted operator-managed bootstrap resumes
using its persisted completion markers; preserve the PVC when restarting it.
