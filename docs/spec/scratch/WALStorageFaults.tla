---------------------------- MODULE WALStorageFaults ----------------------------
(* The publication protocol at the level of single bucket operations: each     *)
(* PUT, CAS, GET and DELETE of claim_log_slot / process_batch / slot_evidence / *)
(* sweep_burned / drop_own_slot (publish.rs), write_checkpoint_inner            *)
(* (checkpoint.rs), cold replay (sync.rs replay_log) and Bridge::catch_up       *)
(* (walgit-server bridge.rs) is its own step, so any other actor and any fault  *)
(* can interleave between two of them.                                          *)
(*                                                                              *)
(* LogSlotClaim answers who may delete a segment when every 412 is truthful.    *)
(* This fragment adds the reply a storage SDK produces when it retries a        *)
(* conditional PUT whose first reply was lost: the write LANDED and the retry   *)
(* answers 412 against our own new version. It also adds the actors that make   *)
(* that reply dangerous or harmless: a checkpointer that folds the log and      *)
(* drops descriptors, readers holding an older manifest, the events bridge.     *)
(*                                                                              *)
(* Toggles, named for the implementation they model:                            *)
(*   Evidence  -- what a writer does with a 412 on its manifest CAS:            *)
(*     "none"   0649bf3a: every 412 is a lost race; drop the own segment.       *)
(*     "listed" 145bc9d: cas_landed; listed exact => committed, else drop.      *)
(*     "slot"   a6bd3e5: slot_evidence; unlisted AND unfolded => drop,          *)
(*              listed exact => committed, otherwise unknown and keep.          *)
(*   Bridge    -- how catch_up treats entries folded before it read them:       *)
(*     "skip"   0649bf3a: count the gap, emit nothing for it.                   *)
(*     "diff"   upstream #109 as written: diff the cursor's refs against the    *)
(*              handle's local refs, read AFTER the sync guard is dropped, so   *)
(*              a concurrent sync on the same handle may have advanced them.    *)
(*     "pinned" the #109 diff against refs paired with the captured manifest.   *)
(*   Collector -- a hypothetical bucket collector deleting folded segments no   *)
(*              longer listed. None exists in the tree; the arm shows the guard *)
(*              one would need (readers holding an older manifest).             *)
(*   WithBridge / WithReader -- enable those actors (state-space control).      *)
(*                                                                              *)
(* Abstractions. One push per writer, one entry per segment, each push creates  *)
(* its own ref (so ref state is the set of pushes applied and a ref conflict is *)
(* only ever the writer's own txn already applied). Bytes are attempt-unique    *)
(* (the publication nonce), so a version is a per-key incarnation and a stale   *)
(* conditional delete never matches a re-create (LogSlotClaim covers ABA and    *)
(* duplicated deletes). The orphan grace is abstracted: a probe may burn an     *)
(* occupied unmoved slot at once. Writers and the checkpointer replay COLD from *)
(* the bucket; warm local state that would mask or heal a missing segment is    *)
(* not modelled. Pack objects, leases and settings are out of scope.            *)

EXTENDS Naturals, FiniteSets

CONSTANTS Evidence, Bridge, Collector, WithBridge, WithReader, Watch

ASSUME Evidence \in {"none", "listed", "slot"}
ASSUME Bridge \in {"skip", "diff", "pinned"}
ASSUME Collector \in BOOLEAN /\ WithBridge \in BOOLEAN /\ WithReader \in BOOLEAN
ASSUME Watch \in {"", "landed412", "foldrace", "selfburn", "swept", "late", "fold", "gapemit"}

Writers == {"a", "b"}
MaxSeq == 3
Seqs == 1..MaxSeq
MaxRetry == 1
MaxEdits == 1
MaxCk == 1
None == "none"
NoSeg == [w |-> None, i |-> 0]

VARIABLES
  seg,     \* seg[s]: NoSeg or [w, i] -- the bytes at log/<s>, incarnation i
  inc,     \* inc[s]: creates ever done at log/<s> (the version counter)
  man,     \* manifest.pb: [ver, head, listed, cp, cpRefs]
  commit,  \* ghost: commit[s] = the segment bytes the CAS committing seq s listed
  edits,   \* head-preserving manifest edits done (annotate_pack)
  wr,      \* per-writer publish state machine
  out,     \* per-writer reply to the client
  infl,    \* infl[w]: an in-flight manifest CAS that may still land
  ck,      \* checkpointer
  rd,      \* cold reader holding a manifest
  cur,     \* events/cursor.json: [seq, refs]
  emitted, \* ghost: writers whose ref event the bridge delivered
  br,      \* bridge between its manifest capture and its cursor write
  seen     \* ghost: the event named by Watch happened (witness arms only)
vars == <<seg, inc, man, commit, edits, wr, out, infl, ck, rd, cur, emitted, br, seen>>

EmptyListed == [s \in Seqs |-> NoSeg]
Man0 == [ver |-> 0, head |-> 0, listed |-> EmptyListed, cp |-> 0, cpRefs |-> {}]

(* ------------------------------ derived ------------------------------- *)
Truth == {commit[s].w : s \in {t \in Seqs : commit[t] # NoSeg}}
TruthAt(h) == {commit[s].w : s \in {t \in Seqs : commit[t] # NoSeg /\ t <= h}}

\* replay_log reads every listed segment past the checkpoint by key: whatever
\* bytes sit there now. A missing one fails the whole sync (store GET 404).
Tail(m) == {s \in Seqs : m.listed[s] # NoSeg /\ s > m.cp}
ReplayOk(m) == \A s \in Tail(m) : seg[s] # NoSeg
ReplayRes(m) == m.cpRefs \cup {seg[s].w : s \in {t \in Tail(m) : seg[t] # NoSeg}}

Own(w) == [w |-> w, i |-> wr[w].ver]

Land(w) ==
  /\ man' = [man EXCEPT !.ver = @ + 1, !.head = wr[w].seq,
                        !.listed[wr[w].seq] = Own(w)]
  /\ commit' = [commit EXCEPT ![wr[w].seq] = Own(w)]

\* Witness bookkeeping only: every arm but its own witness keeps seen FALSE.
Tag(t) == seen' = (seen \/ t = Watch)

\* A finished writer keeps only what an in-flight CAS of its still needs.
Retire(w, pc) ==
  IF infl[w] THEN [wr[w] EXCEPT !.pc = pc, !.burned = {}, !.att = 0]
  ELSE [pc |-> pc, mv |-> 0, seq |-> 0, ver |-> 0, burned |-> {}, att |-> 0]

Done(w, o) == /\ wr' = [wr EXCEPT ![w] = Retire(w, "done")]
              /\ out' = [out EXCEPT ![w] = o]

Init ==
  /\ seg = [s \in Seqs |-> NoSeg] /\ inc = [s \in Seqs |-> 0]
  /\ man = Man0 /\ commit = [s \in Seqs |-> NoSeg] /\ edits = 0
  /\ wr = [w \in Writers |-> [pc |-> "sync", mv |-> 0, seq |-> 0, ver |-> 0,
                              burned |-> {}, att |-> 0]]
  /\ out = [w \in Writers |-> None] /\ infl = [w \in Writers |-> FALSE]
  /\ ck = [pc |-> "idle", mv |-> 0, seq |-> 0, refs |-> {}, att |-> 0, runs |-> 0]
  /\ rd = [pc |-> "idle", m |-> Man0]
  /\ cur = [seq |-> 0, refs |-> {}] /\ emitted = {}
  /\ br = [pc |-> "idle", head |-> 0, refs |-> {}, gap |-> FALSE,
           prev |-> {}, tail |-> {}]
  /\ seen = FALSE

(* ------------------------------ writers ------------------------------- *)
\* process_batch step 1-2: sync (cold replay of the fresh manifest), verify.
\* A failed replay answers the batch with an error; an own txn already in the
\* replayed refs fails its old-value check and is answered `ng`.
Sync(w) ==
  /\ wr[w].pc = "sync"
  /\ IF ~ReplayOk(man) THEN Done(w, "fail") /\ UNCHANGED seen
     ELSE IF w \in ReplayRes(man) THEN Done(w, "ng") /\ UNCHANGED seen
     ELSE /\ wr' = [wr EXCEPT ![w].pc = "claim", ![w].mv = man.ver,
                              ![w].seq = man.head + 1, ![w].burned = {}]
          /\ UNCHANGED <<out, seen>>
  /\ man.head < MaxSeq
  /\ UNCHANGED <<seg, inc, man, commit, edits, infl, ck, rd, cur, emitted, br>>

\* claim_log_slot: PutMode::Create of log/<seq>. "sdk412": the create landed,
\* its reply was lost and the SDK's retry answered 412 against our own bytes.
\* (Spurious 412 on a free key re-probes and retries the same seq: a stutter.
\* Error-after on the create is an orphan plus an unknown reply: Crash covers it.)
Claim(w) ==
  /\ wr[w].pc = "claim"
  /\ IF seg[wr[w].seq] = NoSeg
     THEN \E f \in {"ok", "sdk412"} :
            /\ seg' = [seg EXCEPT ![wr[w].seq] = [w |-> w, i |-> inc[wr[w].seq] + 1]]
            /\ inc' = [inc EXCEPT ![wr[w].seq] = @ + 1]
            /\ wr' = [wr EXCEPT ![w].pc = IF f = "ok" THEN "cas" ELSE "probe",
                                ![w].ver = inc[wr[w].seq] + 1]
     ELSE /\ wr' = [wr EXCEPT ![w].pc = "probe"]   \* truthful 412
          /\ UNCHANGED <<seg, inc>>
  /\ UNCHANGED <<man, commit, edits, out, infl, ck, rd, cur, emitted, br, seen>>

\* The probe after a create 412: head moved past the seq => Contended (re-sync);
\* key gone => retry the create; occupied and unmoved => orphan: burn the seq.
\* The probe cannot tell its OWN landed create from a crashed writer's.
Probe(w) ==
  /\ wr[w].pc = "probe"
  /\ IF man.head >= wr[w].seq
     THEN IF wr[w].att < MaxRetry
          THEN /\ wr' = [wr EXCEPT ![w].pc = "sync", ![w].att = @ + 1]
               /\ UNCHANGED <<out, seen>>
          ELSE Done(w, "fail") /\ UNCHANGED seen
     ELSE IF seg[wr[w].seq] = NoSeg
     THEN wr' = [wr EXCEPT ![w].pc = "claim"] /\ UNCHANGED <<out, seen>>
     ELSE /\ wr[w].seq < MaxSeq
          /\ wr' = [wr EXCEPT ![w].pc = "claim", ![w].seq = @ + 1,
                ![w].burned = @ \cup {<<wr[w].seq, seg[wr[w].seq].i>>}]
          /\ IF seg[wr[w].seq].w = w THEN Tag("selfburn") ELSE UNCHANGED seen
          /\ UNCHANGED out
  /\ UNCHANGED <<seg, inc, man, commit, edits, infl, ck, rd, cur, emitted, br>>

\* The manifest CAS, conditioned on the version the writer synced to.
\*   ok       landed, reply received.
\*   sdk412   landed, reply lost, the SDK's retry answered 412.
\*   spur412  not applied, 412 (a version the store reports moved).
\*   errafter landed, reply lost, a non-412 error surfaced.
\*   inflight not applied yet, a non-412 error surfaced; it may land later.
\* A moved version answers a truthful 412.
Cas(w) ==
  /\ wr[w].pc = "cas"
  /\ IF man.ver = wr[w].mv
     THEN \E f \in {"ok", "sdk412", "spur412", "errafter", "inflight"} :
            /\ IF f \in {"ok", "sdk412", "errafter"} THEN Land(w)
               ELSE UNCHANGED <<man, commit>>
            /\ infl' = [infl EXCEPT ![w] = (f = "inflight")]
            /\ wr' = [wr EXCEPT ![w].pc = CASE f = "ok" -> "sweep"
                                            [] f \in {"sdk412", "spur412"} -> "lost"
                                            [] OTHER -> "ambig"]
            /\ IF f = "sdk412" THEN Tag("landed412") ELSE UNCHANGED seen
     ELSE /\ wr' = [wr EXCEPT ![w].pc = "lost"]
          /\ UNCHANGED <<man, commit, infl, seen>>
  /\ UNCHANGED <<seg, inc, edits, out, ck, rd, cur, emitted, br>>

\* drop_own_slot: CAS-delete our segment at the exact version we wrote.
DropOwn(w) ==
  seg' = IF seg[wr[w].seq] = Own(w)
         THEN [seg EXCEPT ![wr[w].seq] = NoSeg] ELSE seg

RetryOrFail(w) ==
  IF wr[w].att < MaxRetry
  THEN wr' = [wr EXCEPT ![w].pc = "sync", ![w].att = @ + 1] /\ UNCHANGED out
  ELSE Done(w, "fail")

\* After a 412: what the writer reads before deciding (one fresh manifest GET
\* plus, for the exact-bytes check, one segment GET -- a separate step from the
\* CAS, so a checkpoint can fold in between: the upstream #104 race).
ListedExact(w) == man.listed[wr[w].seq] = Own(w) /\ seg[wr[w].seq] = Own(w)

Lost(w) ==
  /\ wr[w].pc = "lost"
  /\ CASE Evidence = "none" ->
            /\ DropOwn(w) /\ RetryOrFail(w) /\ UNCHANGED seen
       [] Evidence = "listed" ->
            IF ListedExact(w)
            THEN wr' = [wr EXCEPT ![w].pc = "sweep"] /\ UNCHANGED <<seg, out, seen>>
            ELSE /\ DropOwn(w) /\ RetryOrFail(w)
                 /\ IF w \in Truth THEN Tag("foldrace") ELSE UNCHANGED seen
       [] OTHER ->
            IF man.listed[wr[w].seq] # NoSeg
            THEN IF ListedExact(w)
                 THEN wr' = [wr EXCEPT ![w].pc = "sweep"] /\ UNCHANGED <<seg, out, seen>>
                 ELSE Done(w, "unknown") /\ UNCHANGED <<seg, seen>>
            ELSE IF man.cp >= wr[w].seq
            THEN /\ Done(w, "unknown") /\ UNCHANGED seg
                 /\ IF w \in Truth THEN Tag("foldrace") ELSE UNCHANGED seen
            ELSE DropOwn(w) /\ RetryOrFail(w) /\ UNCHANGED seen
  /\ UNCHANGED <<inc, man, commit, edits, infl, ck, rd, cur, emitted, br>>

\* cas_landed after a non-412 error: listed exact => committed; otherwise the
\* outcome is unknown and the segment stays (the write may still land).
Ambig(w) ==
  /\ wr[w].pc = "ambig"
  /\ IF ListedExact(w)
     THEN wr' = [wr EXCEPT ![w].pc = "sweep"] /\ UNCHANGED out
     ELSE Done(w, "unknown")
  /\ UNCHANGED <<seg, inc, man, commit, edits, infl, ck, rd, cur, emitted, br, seen>>

\* After the commit: sweep_burned (conditional deletes at the observed version),
\* then the `ok` reply -- process_batch sweeps before it answers.
Sweep(w) ==
  /\ wr[w].pc = "sweep"
  /\ seg' = [s \in Seqs |->
               IF \E b \in wr[w].burned : b[1] = s /\ b[2] = seg[s].i /\ seg[s] # NoSeg
               THEN NoSeg ELSE seg[s]]
  /\ IF wr[w].burned # {} THEN Tag("swept") ELSE UNCHANGED seen
  /\ Done(w, "ack")
  /\ UNCHANGED <<inc, man, commit, edits, infl, ck, rd, cur, emitted, br>>

\* The store lands an in-flight CAS whenever its condition still holds -- also
\* after the sender gave up or crashed.
LandLate(w) ==
  /\ infl[w] /\ man.ver = wr[w].mv
  /\ Land(w)
  /\ infl' = [infl EXCEPT ![w] = FALSE]
  /\ wr' = IF wr[w].pc \in {"done", "crashed"}
           THEN [wr EXCEPT ![w] = [pc |-> wr[w].pc, mv |-> 0, seq |-> 0, ver |-> 0,
                                   burned |-> {}, att |-> 0]]
           ELSE wr
  /\ Tag("late")
  /\ UNCHANGED <<seg, inc, edits, out, ck, rd, cur, emitted, br>>

\* A crash loses all local state; the bucket keeps everything, and a CAS that
\* was being sent may still land.
Crash(w) ==
  /\ wr[w].pc \notin {"done", "crashed"}
  /\ infl' = [infl EXCEPT ![w] = @ \/ wr[w].pc = "cas"]
  /\ wr' = [wr EXCEPT ![w] = IF infl'[w]
                              THEN [@ EXCEPT !.pc = "crashed", !.burned = {}, !.att = 0]
                              ELSE [pc |-> "crashed", mv |-> 0, seq |-> 0, ver |-> 0,
                                    burned |-> {}, att |-> 0]]
  /\ UNCHANGED <<seg, inc, man, commit, edits, out, ck, rd, cur, emitted, br, seen>>

\* A head-preserving manifest edit (annotate_pack / classification): the CAS
\* token moves, the log does not.
Edit ==
  /\ edits < MaxEdits
  /\ edits' = edits + 1
  /\ man' = [man EXCEPT !.ver = @ + 1]
  /\ UNCHANGED <<seg, inc, commit, wr, out, infl, ck, rd, cur, emitted, br, seen>>

(* ---------------------------- checkpointer ---------------------------- *)
\* write_checkpoint_inner: refs-level sync, snapshot at head, immutable cp
\* objects (attempt-unique keys: a failure there is garbage, never a hazard),
\* then the manifest CAS: checkpoint = seq, min_seq = seq+1, drop descriptors
\* with last_seq <= seq. On 412: re-sync, and stop if a checkpoint at or past
\* seq is now in place, else retry on the new basis with the OLD snapshot.
CkView ==
  /\ ck.pc = "idle" /\ ck.runs < MaxCk
  /\ man.head > man.cp /\ ReplayOk(man)
  /\ ck' = [ck EXCEPT !.pc = "cas", !.mv = man.ver, !.seq = man.head,
                      !.refs = ReplayRes(man), !.att = 0]
  /\ UNCHANGED <<seg, inc, man, commit, edits, wr, out, infl, rd, cur, emitted, br, seen>>

CkLand ==
  man' = [man EXCEPT !.ver = @ + 1, !.cp = ck.seq, !.cpRefs = ck.refs,
                     !.listed = [s \in Seqs |-> IF s <= ck.seq THEN NoSeg
                                                ELSE man.listed[s]]]

CkCas ==
  /\ ck.pc = "cas"
  /\ IF man.ver = ck.mv
     THEN \E f \in {"ok", "sdk412"} :
            /\ CkLand
            /\ ck' = IF f = "ok" THEN [ck EXCEPT !.pc = "idle", !.runs = @ + 1]
                     ELSE [ck EXCEPT !.pc = "retry"]
            /\ Tag("fold")
     ELSE /\ ck' = [ck EXCEPT !.pc = "retry"]
          /\ UNCHANGED <<man, seen>>
  /\ UNCHANGED <<seg, inc, commit, edits, wr, out, infl, rd, cur, emitted, br>>

CkRetry ==
  /\ ck.pc = "retry"
  /\ ck' = IF man.cp >= ck.seq \/ ~ReplayOk(man) \/ ck.att >= MaxRetry
           THEN [ck EXCEPT !.pc = "idle", !.runs = @ + 1]
           ELSE [ck EXCEPT !.pc = "cas", !.mv = man.ver, !.att = @ + 1]
  /\ UNCHANGED <<seg, inc, man, commit, edits, wr, out, infl, rd, cur, emitted, br, seen>>

\* Hypothetical: delete a folded segment the current manifest no longer lists.
Collect ==
  /\ Collector
  /\ \E s \in Seqs :
       /\ s <= man.cp /\ seg[s] # NoSeg /\ man.listed[s] = NoSeg
       /\ seg' = [seg EXCEPT ![s] = NoSeg]
  /\ UNCHANGED <<inc, man, commit, edits, wr, out, infl, ck, rd, cur, emitted, br, seen>>

(* ------------------------------- reader ------------------------------- *)
\* A cold open: the manifest GET, later the segment GETs through that manifest
\* (read_log_manifest / replay_log through the caller's manifest).
ReadBegin ==
  /\ WithReader /\ rd.pc = "idle"
  /\ rd' = [pc |-> "held", m |-> man]
  /\ UNCHANGED <<seg, inc, man, commit, edits, wr, out, infl, ck, cur, emitted, br, seen>>

ReadEnd ==
  /\ rd.pc = "held"
  /\ rd' = [pc |-> "idle", m |-> Man0]
  /\ UNCHANGED <<seg, inc, man, commit, edits, wr, out, infl, ck, cur, emitted, br, seen>>

(* ------------------------------- bridge ------------------------------- *)
\* catch_up, first half: sync_refs, capture the manifest, read the cursor and
\* the entries (from, head] through that manifest. readable_from = min_seq - 1,
\* which is the checkpoint seq.
BrCapture ==
  /\ WithBridge /\ br.pc = "idle"
  /\ man.head > cur.seq
  /\ ReplayOk(man)
  /\ LET gap == cur.seq < man.cp
         from == IF gap THEN man.cp ELSE cur.seq
     IN br' = [pc |-> "refs", head |-> man.head, refs |-> ReplayRes(man),
               gap |-> gap, prev |-> cur.refs,
               tail |-> {seg[s].w : s \in {t \in Tail(man) : t > from}}]
  /\ UNCHANGED <<seg, inc, man, commit, edits, wr, out, infl, ck, rd, cur, emitted, seen>>

\* Second half: read the "current" refs for the gap diff and the next cursor
\* (#109 reads the handle's local refs here, after the sync guard is dropped:
\* another sync on the same handle may have moved them to a later manifest),
\* deliver, CAS the cursor to the captured head.
BrFinish ==
  /\ br.pc = "refs"
  /\ Bridge # "diff" \/ ReplayOk(man)
  /\ LET refs == IF Bridge = "diff" THEN ReplayRes(man) ELSE br.refs
         gapEv == IF br.gap /\ Bridge # "skip" THEN refs \ br.prev ELSE {}
     IN /\ emitted' = emitted \cup br.tail \cup gapEv
        /\ cur' = [seq |-> br.head, refs |-> IF Bridge = "skip" THEN {} ELSE refs]
        /\ IF gapEv # {} THEN Tag("gapemit") ELSE UNCHANGED seen
  /\ br' = [br EXCEPT !.pc = "idle"]
  /\ UNCHANGED <<seg, inc, man, commit, edits, wr, out, infl, ck, rd>>

(* -------------------------------- spec -------------------------------- *)
WorkNext ==
  \/ Edit \/ CkView \/ CkCas \/ CkRetry \/ Collect
  \/ ReadBegin \/ ReadEnd \/ BrCapture \/ BrFinish
  \/ \E w \in Writers :
       Sync(w) \/ Claim(w) \/ Probe(w) \/ Cas(w) \/ Lost(w) \/ Ambig(w)
       \/ Sweep(w) \/ LandLate(w) \/ Crash(w)

Next == WorkNext \/ UNCHANGED vars
Spec == Init /\ [][Next]_vars

(* ----------------------------- invariants ----------------------------- *)
TypeOK ==
  /\ man.head \in 0..MaxSeq /\ man.cp \in 0..MaxSeq /\ man.cp <= man.head
  /\ \A w \in Writers : out[w] \in {None, "ack", "ng", "fail", "unknown"}
  /\ \A s \in Seqs : commit[s] # NoSeg => s <= man.head

\* 1. An acknowledged push is reachable from the bucket: the current manifest
\*    replays, and its ref update is in the replayed state.
AckedDurable ==
  \A w \in Writers : out[w] = "ack" =>
     /\ w \in Truth /\ ReplayOk(man) /\ w \in ReplayRes(man)

\* 2. A committed segment is never deleted or replaced. Every committed
\*    manifest that listed it may still be held by a reader (a cold open between
\*    its manifest GET and its segment GETs), and a checkpoint that folded it
\*    does not change that, so without a reader-safe collector the segment must
\*    simply stay. Collector arms use the weaker, reader-relative form.
CommittedSegmentsKept == \A s \in Seqs : commit[s] # NoSeg => seg[s] = commit[s]
Intact(m) == \A s \in Tail(m) : seg[s] = m.listed[s]
SegmentsIntact == Intact(man) /\ (rd.pc = "held" => Intact(rd.m))

\* 3. Replay from the bucket alone (any instance, after any crash) yields the
\*    fold of exactly the committed entries -- nothing lost, nothing phantom.
ColdReplay == ReplayOk(man) /\ ReplayRes(man) = Truth
HeldReplay == rd.pc = "held" => (ReplayOk(rd.m) /\ ReplayRes(rd.m) = TruthAt(rd.m.head))

\* A checkpoint folds only committed state.
NoPhantomFold == man.cpRefs \subseteq Truth

\* 4. Every committed ref change at or below the cursor reached the sink,
\*    including entries a checkpoint folded before the bridge read them.
BridgeComplete ==
  \A s \in Seqs : (commit[s] # NoSeg /\ s <= cur.seq) => commit[s].w \in emitted

\* Sanity: a reply of failure never answers a push that committed.
NoCommittedReportedFailed ==
  \A w \in Writers : out[w] \in {"ng", "fail"} => w \notin Truth

\* Sanity (action): the manifest only moves forward.
Monotone ==
  [][/\ man'.ver >= man.ver /\ man'.head >= man.head /\ man'.cp >= man.cp
     /\ \A s \in Seqs : commit[s] # NoSeg => commit'[s] = commit[s]]_vars

(* Reachability witnesses (negated; each must FAIL in the arm named in      *)
(* cases.tsv, or the model is vacuous there).                               *)
NoBothAck == ~(\A w \in Writers : out[w] = "ack")
NoWatched == ~seen
NoWatchedAck == ~(seen /\ \E w \in Writers : out[w] = "ack")
=============================================================================
