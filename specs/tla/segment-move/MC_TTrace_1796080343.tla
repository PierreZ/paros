---- MODULE MC_TTrace_1796080343 ----
EXTENDS Sequences, TLCExt, MC, Toolbox, Naturals, TLC, MC_TEConstants

_expression ==
    LET MC_TEExpression == INSTANCE MC_TEExpression
    IN MC_TEExpression!expression
----

_trace ==
    LET MC_TETrace == INSTANCE MC_TETrace
    IN MC_TETrace!trace
----

_inv ==
    ~(
        TLCGet("level") = Len(_TETrace)
        /\
        phase = (<<"idle", "idle", "p2">>)
        /\
        next = (<<0, 0, 2>>)
        /\
        msgs = ({[bal |-> 3, from |-> 0, type |-> "1a"], [bal |-> 3, val |-> roll3, type |-> "2a", slot |-> 0], [bal |-> 3, val |-> cmd, type |-> "2a", slot |-> 1], [bal |-> 3, val |-> roll3, type |-> "2b", acc |-> c1, slot |-> 0], [bal |-> 3, val |-> cmd, type |-> "2b", acc |-> c1, slot |-> 1], [bal |-> 3, from |-> 0, type |-> "1b", acc |-> c1, rep |-> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"])]})
        /\
        wiped = ({})
        /\
        learned = ((a1 :> (0 :> roll3 @@ 1 :> cmd @@ 2 :> "none") @@ b1 :> (0 :> "none" @@ 1 :> "none" @@ 2 :> "none") @@ c1 :> (0 :> "none" @@ 1 :> "none" @@ 2 :> "none")))
        /\
        sealed = ({})
        /\
        hist = (<<{}, {}, {}>>)
        /\
        prom = ((a1 :> 3 @@ b1 :> 0 @@ c1 :> 3))
        /\
        wm = (0)
        /\
        from = (<<0, 0, 0>>)
        /\
        floor = ((a1 :> 0 @@ b1 :> 2 @@ c1 :> 2))
        /\
        fence = (<<0, 0, 1>>)
        /\
        vote = ((a1 :> (0 :> [bal |-> 3, val |-> roll3] @@ 1 :> [bal |-> 3, val |-> cmd] @@ 2 :> [bal |-> 0, val |-> "none"]) @@ b1 :> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"]) @@ c1 :> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"])))
        /\
        base = (<<0, 0, 0>>)
    )
----

_init ==
    /\ phase = _TETrace[1].phase
    /\ prom = _TETrace[1].prom
    /\ floor = _TETrace[1].floor
    /\ fence = _TETrace[1].fence
    /\ from = _TETrace[1].from
    /\ sealed = _TETrace[1].sealed
    /\ wiped = _TETrace[1].wiped
    /\ hist = _TETrace[1].hist
    /\ learned = _TETrace[1].learned
    /\ msgs = _TETrace[1].msgs
    /\ vote = _TETrace[1].vote
    /\ next = _TETrace[1].next
    /\ base = _TETrace[1].base
    /\ wm = _TETrace[1].wm
----

_next ==
    /\ \E i,j \in DOMAIN _TETrace:
        /\ \/ /\ j = i + 1
              /\ i = TLCGet("level")
        /\ phase  = _TETrace[i].phase
        /\ phase' = _TETrace[j].phase
        /\ prom  = _TETrace[i].prom
        /\ prom' = _TETrace[j].prom
        /\ floor  = _TETrace[i].floor
        /\ floor' = _TETrace[j].floor
        /\ fence  = _TETrace[i].fence
        /\ fence' = _TETrace[j].fence
        /\ from  = _TETrace[i].from
        /\ from' = _TETrace[j].from
        /\ sealed  = _TETrace[i].sealed
        /\ sealed' = _TETrace[j].sealed
        /\ wiped  = _TETrace[i].wiped
        /\ wiped' = _TETrace[j].wiped
        /\ hist  = _TETrace[i].hist
        /\ hist' = _TETrace[j].hist
        /\ learned  = _TETrace[i].learned
        /\ learned' = _TETrace[j].learned
        /\ msgs  = _TETrace[i].msgs
        /\ msgs' = _TETrace[j].msgs
        /\ vote  = _TETrace[i].vote
        /\ vote' = _TETrace[j].vote
        /\ next  = _TETrace[i].next
        /\ next' = _TETrace[j].next
        /\ base  = _TETrace[i].base
        /\ base' = _TETrace[j].base
        /\ wm  = _TETrace[i].wm
        /\ wm' = _TETrace[j].wm

\* Uncomment the ASSUME below to write the states of the error trace
\* to the given file in Json format. Note that you can pass any tuple
\* to `JsonSerialize`. For example, a sub-sequence of _TETrace.
    \* ASSUME
    \*     LET J == INSTANCE Json
    \*         IN J!JsonSerialize("MC_TTrace_1796080343.json", _TETrace)

=============================================================================

 Note that you can extract this module `MC_TEExpression`
  to a dedicated file to reuse `expression` (the module in the 
  dedicated `MC_TEExpression.tla` file takes precedence 
  over the module `MC_TEExpression` below).

---- MODULE MC_TEExpression ----
EXTENDS Sequences, TLCExt, MC, Toolbox, Naturals, TLC, MC_TEConstants

expression == 
    [
        \* To hide variables of the `MC` spec from the error trace,
        \* remove the variables below.  The trace will be written in the order
        \* of the fields of this record.
        phase |-> phase
        ,prom |-> prom
        ,floor |-> floor
        ,fence |-> fence
        ,from |-> from
        ,sealed |-> sealed
        ,wiped |-> wiped
        ,hist |-> hist
        ,learned |-> learned
        ,msgs |-> msgs
        ,vote |-> vote
        ,next |-> next
        ,base |-> base
        ,wm |-> wm
        
        \* Put additional constant-, state-, and action-level expressions here:
        \* ,_stateNumber |-> _TEPosition
        \* ,_phaseUnchanged |-> phase = phase'
        
        \* Format the `phase` variable as Json value.
        \* ,_phaseJson |->
        \*     LET J == INSTANCE Json
        \*     IN J!ToJson(phase)
        
        \* Lastly, you may build expressions over arbitrary sets of states by
        \* leveraging the _TETrace operator.  For example, this is how to
        \* count the number of times a spec variable changed up to the current
        \* state in the trace.
        \* ,_phaseModCount |->
        \*     LET F[s \in DOMAIN _TETrace] ==
        \*         IF s = 1 THEN 0
        \*         ELSE IF _TETrace[s].phase # _TETrace[s-1].phase
        \*             THEN 1 + F[s-1] ELSE F[s-1]
        \*     IN F[_TEPosition - 1]
    ]

=============================================================================



Parsing and semantic processing can take forever if the trace below is long.
 In this case, it is advised to uncomment the module below to deserialize the
 trace from a generated binary file.

\*
\*---- MODULE MC_TETrace ----
\*EXTENDS IOUtils, MC, TLC, MC_TEConstants
\*
\*trace == IODeserialize("MC_TTrace_1796080343.bin", TRUE)
\*
\*=============================================================================
\*

---- MODULE MC_TETrace ----
EXTENDS MC, TLC, MC_TEConstants

trace == 
    <<
    ([phase |-> <<"idle", "idle", "idle">>,next |-> <<0, 0, 0>>,msgs |-> {},wiped |-> {},learned |-> (a1 :> (0 :> "none" @@ 1 :> "none" @@ 2 :> "none") @@ b1 :> (0 :> "none" @@ 1 :> "none" @@ 2 :> "none") @@ c1 :> (0 :> "none" @@ 1 :> "none" @@ 2 :> "none")),sealed |-> {},hist |-> <<{}, {}, {}>>,prom |-> (a1 :> 0 @@ b1 :> 0 @@ c1 :> 0),wm |-> 0,from |-> <<0, 0, 0>>,floor |-> (a1 :> 0 @@ b1 :> 0 @@ c1 :> 0),fence |-> <<0, 0, 0>>,vote |-> (a1 :> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"]) @@ b1 :> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"]) @@ c1 :> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"])),base |-> <<0, 0, 0>>]),
    ([phase |-> <<"idle", "idle", "p1">>,next |-> <<0, 0, 0>>,msgs |-> {[bal |-> 3, from |-> 0, type |-> "1a"], [bal |-> 3, from |-> 0, type |-> "1b", acc |-> c1, rep |-> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"])]},wiped |-> {},learned |-> (a1 :> (0 :> "none" @@ 1 :> "none" @@ 2 :> "none") @@ b1 :> (0 :> "none" @@ 1 :> "none" @@ 2 :> "none") @@ c1 :> (0 :> "none" @@ 1 :> "none" @@ 2 :> "none")),sealed |-> {},hist |-> <<{}, {}, {}>>,prom |-> (a1 :> 0 @@ b1 :> 0 @@ c1 :> 3),wm |-> 0,from |-> <<0, 0, 0>>,floor |-> (a1 :> 0 @@ b1 :> 0 @@ c1 :> 0),fence |-> <<0, 0, 0>>,vote |-> (a1 :> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"]) @@ b1 :> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"]) @@ c1 :> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"])),base |-> <<0, 0, 0>>]),
    ([phase |-> <<"idle", "idle", "p2">>,next |-> <<0, 0, 1>>,msgs |-> {[bal |-> 3, from |-> 0, type |-> "1a"], [bal |-> 3, val |-> roll3, type |-> "2a", slot |-> 0], [bal |-> 3, from |-> 0, type |-> "1b", acc |-> c1, rep |-> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"])]},wiped |-> {},learned |-> (a1 :> (0 :> "none" @@ 1 :> "none" @@ 2 :> "none") @@ b1 :> (0 :> "none" @@ 1 :> "none" @@ 2 :> "none") @@ c1 :> (0 :> "none" @@ 1 :> "none" @@ 2 :> "none")),sealed |-> {},hist |-> <<{}, {}, {}>>,prom |-> (a1 :> 0 @@ b1 :> 0 @@ c1 :> 3),wm |-> 0,from |-> <<0, 0, 0>>,floor |-> (a1 :> 0 @@ b1 :> 0 @@ c1 :> 0),fence |-> <<0, 0, 1>>,vote |-> (a1 :> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"]) @@ b1 :> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"]) @@ c1 :> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"])),base |-> <<0, 0, 0>>]),
    ([phase |-> <<"idle", "idle", "p2">>,next |-> <<0, 0, 1>>,msgs |-> {[bal |-> 3, from |-> 0, type |-> "1a"], [bal |-> 3, val |-> roll3, type |-> "2a", slot |-> 0], [bal |-> 3, val |-> roll3, type |-> "2b", acc |-> c1, slot |-> 0], [bal |-> 3, from |-> 0, type |-> "1b", acc |-> c1, rep |-> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"])]},wiped |-> {},learned |-> (a1 :> (0 :> "none" @@ 1 :> "none" @@ 2 :> "none") @@ b1 :> (0 :> "none" @@ 1 :> "none" @@ 2 :> "none") @@ c1 :> (0 :> "none" @@ 1 :> "none" @@ 2 :> "none")),sealed |-> {},hist |-> <<{}, {}, {}>>,prom |-> (a1 :> 0 @@ b1 :> 0 @@ c1 :> 3),wm |-> 0,from |-> <<0, 0, 0>>,floor |-> (a1 :> 0 @@ b1 :> 0 @@ c1 :> 0),fence |-> <<0, 0, 1>>,vote |-> (a1 :> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"]) @@ b1 :> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"]) @@ c1 :> (0 :> [bal |-> 3, val |-> roll3] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"])),base |-> <<0, 0, 0>>]),
    ([phase |-> <<"idle", "idle", "p2">>,next |-> <<0, 0, 2>>,msgs |-> {[bal |-> 3, from |-> 0, type |-> "1a"], [bal |-> 3, val |-> roll3, type |-> "2a", slot |-> 0], [bal |-> 3, val |-> cmd, type |-> "2a", slot |-> 1], [bal |-> 3, val |-> roll3, type |-> "2b", acc |-> c1, slot |-> 0], [bal |-> 3, from |-> 0, type |-> "1b", acc |-> c1, rep |-> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"])]},wiped |-> {},learned |-> (a1 :> (0 :> "none" @@ 1 :> "none" @@ 2 :> "none") @@ b1 :> (0 :> "none" @@ 1 :> "none" @@ 2 :> "none") @@ c1 :> (0 :> "none" @@ 1 :> "none" @@ 2 :> "none")),sealed |-> {},hist |-> <<{}, {}, {}>>,prom |-> (a1 :> 0 @@ b1 :> 0 @@ c1 :> 3),wm |-> 0,from |-> <<0, 0, 0>>,floor |-> (a1 :> 0 @@ b1 :> 0 @@ c1 :> 0),fence |-> <<0, 0, 1>>,vote |-> (a1 :> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"]) @@ b1 :> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"]) @@ c1 :> (0 :> [bal |-> 3, val |-> roll3] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"])),base |-> <<0, 0, 0>>]),
    ([phase |-> <<"idle", "idle", "p2">>,next |-> <<0, 0, 2>>,msgs |-> {[bal |-> 3, from |-> 0, type |-> "1a"], [bal |-> 3, val |-> roll3, type |-> "2a", slot |-> 0], [bal |-> 3, val |-> cmd, type |-> "2a", slot |-> 1], [bal |-> 3, val |-> roll3, type |-> "2b", acc |-> c1, slot |-> 0], [bal |-> 3, val |-> cmd, type |-> "2b", acc |-> c1, slot |-> 1], [bal |-> 3, from |-> 0, type |-> "1b", acc |-> c1, rep |-> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"])]},wiped |-> {},learned |-> (a1 :> (0 :> "none" @@ 1 :> "none" @@ 2 :> "none") @@ b1 :> (0 :> "none" @@ 1 :> "none" @@ 2 :> "none") @@ c1 :> (0 :> "none" @@ 1 :> "none" @@ 2 :> "none")),sealed |-> {},hist |-> <<{}, {}, {}>>,prom |-> (a1 :> 0 @@ b1 :> 0 @@ c1 :> 3),wm |-> 0,from |-> <<0, 0, 0>>,floor |-> (a1 :> 0 @@ b1 :> 0 @@ c1 :> 0),fence |-> <<0, 0, 1>>,vote |-> (a1 :> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"]) @@ b1 :> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"]) @@ c1 :> (0 :> [bal |-> 3, val |-> roll3] @@ 1 :> [bal |-> 3, val |-> cmd] @@ 2 :> [bal |-> 0, val |-> "none"])),base |-> <<0, 0, 0>>]),
    ([phase |-> <<"idle", "idle", "p2">>,next |-> <<0, 0, 2>>,msgs |-> {[bal |-> 3, from |-> 0, type |-> "1a"], [bal |-> 3, val |-> roll3, type |-> "2a", slot |-> 0], [bal |-> 3, val |-> cmd, type |-> "2a", slot |-> 1], [bal |-> 3, val |-> roll3, type |-> "2b", acc |-> c1, slot |-> 0], [bal |-> 3, val |-> cmd, type |-> "2b", acc |-> c1, slot |-> 1], [bal |-> 3, from |-> 0, type |-> "1b", acc |-> c1, rep |-> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"])]},wiped |-> {},learned |-> (a1 :> (0 :> "none" @@ 1 :> "none" @@ 2 :> "none") @@ b1 :> (0 :> "none" @@ 1 :> "none" @@ 2 :> "none") @@ c1 :> (0 :> roll3 @@ 1 :> "none" @@ 2 :> "none")),sealed |-> {},hist |-> <<{}, {}, {}>>,prom |-> (a1 :> 0 @@ b1 :> 0 @@ c1 :> 3),wm |-> 0,from |-> <<0, 0, 0>>,floor |-> (a1 :> 0 @@ b1 :> 0 @@ c1 :> 0),fence |-> <<0, 0, 1>>,vote |-> (a1 :> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"]) @@ b1 :> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"]) @@ c1 :> (0 :> [bal |-> 3, val |-> roll3] @@ 1 :> [bal |-> 3, val |-> cmd] @@ 2 :> [bal |-> 0, val |-> "none"])),base |-> <<0, 0, 0>>]),
    ([phase |-> <<"idle", "idle", "p2">>,next |-> <<0, 0, 2>>,msgs |-> {[bal |-> 3, from |-> 0, type |-> "1a"], [bal |-> 3, val |-> roll3, type |-> "2a", slot |-> 0], [bal |-> 3, val |-> cmd, type |-> "2a", slot |-> 1], [bal |-> 3, val |-> roll3, type |-> "2b", acc |-> c1, slot |-> 0], [bal |-> 3, val |-> cmd, type |-> "2b", acc |-> c1, slot |-> 1], [bal |-> 3, from |-> 0, type |-> "1b", acc |-> c1, rep |-> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"])]},wiped |-> {},learned |-> (a1 :> (0 :> "none" @@ 1 :> "none" @@ 2 :> "none") @@ b1 :> (0 :> "none" @@ 1 :> "none" @@ 2 :> "none") @@ c1 :> (0 :> roll3 @@ 1 :> cmd @@ 2 :> "none")),sealed |-> {},hist |-> <<{}, {}, {}>>,prom |-> (a1 :> 0 @@ b1 :> 0 @@ c1 :> 3),wm |-> 0,from |-> <<0, 0, 0>>,floor |-> (a1 :> 0 @@ b1 :> 0 @@ c1 :> 0),fence |-> <<0, 0, 1>>,vote |-> (a1 :> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"]) @@ b1 :> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"]) @@ c1 :> (0 :> [bal |-> 3, val |-> roll3] @@ 1 :> [bal |-> 3, val |-> cmd] @@ 2 :> [bal |-> 0, val |-> "none"])),base |-> <<0, 0, 0>>]),
    ([phase |-> <<"idle", "idle", "p2">>,next |-> <<0, 0, 2>>,msgs |-> {[bal |-> 3, from |-> 0, type |-> "1a"], [bal |-> 3, val |-> roll3, type |-> "2a", slot |-> 0], [bal |-> 3, val |-> cmd, type |-> "2a", slot |-> 1], [bal |-> 3, val |-> roll3, type |-> "2b", acc |-> c1, slot |-> 0], [bal |-> 3, val |-> cmd, type |-> "2b", acc |-> c1, slot |-> 1], [bal |-> 3, from |-> 0, type |-> "1b", acc |-> c1, rep |-> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"])]},wiped |-> {},learned |-> (a1 :> (0 :> roll3 @@ 1 :> cmd @@ 2 :> "none") @@ b1 :> (0 :> "none" @@ 1 :> "none" @@ 2 :> "none") @@ c1 :> (0 :> roll3 @@ 1 :> cmd @@ 2 :> "none")),sealed |-> {},hist |-> <<{}, {}, {}>>,prom |-> (a1 :> 3 @@ b1 :> 0 @@ c1 :> 3),wm |-> 0,from |-> <<0, 0, 0>>,floor |-> (a1 :> 0 @@ b1 :> 0 @@ c1 :> 0),fence |-> <<0, 0, 1>>,vote |-> (a1 :> (0 :> [bal |-> 3, val |-> roll3] @@ 1 :> [bal |-> 3, val |-> cmd] @@ 2 :> [bal |-> 0, val |-> "none"]) @@ b1 :> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"]) @@ c1 :> (0 :> [bal |-> 3, val |-> roll3] @@ 1 :> [bal |-> 3, val |-> cmd] @@ 2 :> [bal |-> 0, val |-> "none"])),base |-> <<0, 0, 0>>]),
    ([phase |-> <<"idle", "idle", "p2">>,next |-> <<0, 0, 2>>,msgs |-> {[bal |-> 3, from |-> 0, type |-> "1a"], [bal |-> 3, val |-> roll3, type |-> "2a", slot |-> 0], [bal |-> 3, val |-> cmd, type |-> "2a", slot |-> 1], [bal |-> 3, val |-> roll3, type |-> "2b", acc |-> c1, slot |-> 0], [bal |-> 3, val |-> cmd, type |-> "2b", acc |-> c1, slot |-> 1], [bal |-> 3, from |-> 0, type |-> "1b", acc |-> c1, rep |-> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"])]},wiped |-> {},learned |-> (a1 :> (0 :> roll3 @@ 1 :> cmd @@ 2 :> "none") @@ b1 :> (0 :> "none" @@ 1 :> "none" @@ 2 :> "none") @@ c1 :> (0 :> roll3 @@ 1 :> cmd @@ 2 :> "none")),sealed |-> {},hist |-> <<{}, {}, {}>>,prom |-> (a1 :> 3 @@ b1 :> 0 @@ c1 :> 3),wm |-> 0,from |-> <<0, 0, 0>>,floor |-> (a1 :> 0 @@ b1 :> 2 @@ c1 :> 0),fence |-> <<0, 0, 1>>,vote |-> (a1 :> (0 :> [bal |-> 3, val |-> roll3] @@ 1 :> [bal |-> 3, val |-> cmd] @@ 2 :> [bal |-> 0, val |-> "none"]) @@ b1 :> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"]) @@ c1 :> (0 :> [bal |-> 3, val |-> roll3] @@ 1 :> [bal |-> 3, val |-> cmd] @@ 2 :> [bal |-> 0, val |-> "none"])),base |-> <<0, 0, 0>>]),
    ([phase |-> <<"idle", "idle", "p2">>,next |-> <<0, 0, 2>>,msgs |-> {[bal |-> 3, from |-> 0, type |-> "1a"], [bal |-> 3, val |-> roll3, type |-> "2a", slot |-> 0], [bal |-> 3, val |-> cmd, type |-> "2a", slot |-> 1], [bal |-> 3, val |-> roll3, type |-> "2b", acc |-> c1, slot |-> 0], [bal |-> 3, val |-> cmd, type |-> "2b", acc |-> c1, slot |-> 1], [bal |-> 3, from |-> 0, type |-> "1b", acc |-> c1, rep |-> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"])]},wiped |-> {},learned |-> (a1 :> (0 :> roll3 @@ 1 :> cmd @@ 2 :> "none") @@ b1 :> (0 :> "none" @@ 1 :> "none" @@ 2 :> "none") @@ c1 :> (0 :> "none" @@ 1 :> "none" @@ 2 :> "none")),sealed |-> {},hist |-> <<{}, {}, {}>>,prom |-> (a1 :> 3 @@ b1 :> 0 @@ c1 :> 3),wm |-> 0,from |-> <<0, 0, 0>>,floor |-> (a1 :> 0 @@ b1 :> 2 @@ c1 :> 2),fence |-> <<0, 0, 1>>,vote |-> (a1 :> (0 :> [bal |-> 3, val |-> roll3] @@ 1 :> [bal |-> 3, val |-> cmd] @@ 2 :> [bal |-> 0, val |-> "none"]) @@ b1 :> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"]) @@ c1 :> (0 :> [bal |-> 0, val |-> "none"] @@ 1 :> [bal |-> 0, val |-> "none"] @@ 2 :> [bal |-> 0, val |-> "none"])),base |-> <<0, 0, 0>>])
    >>
----


=============================================================================

---- MODULE MC_TEConstants ----
EXTENDS MC

CONSTANTS noop, cmd

=============================================================================

---- CONFIG MC_TTrace_1796080343 ----
CONSTANTS
    a1 = a1
    a2 = a2
    a3 = a3
    b1 = b1
    b2 = b2
    b3 = b3
    c1 = c1
    roll2 = roll2
    roll3 = roll3
    noop = noop
    cmd = cmd
    Acceptors = { a1 , b1 , c1 }
    Commands = { cmd }
    Noop = noop
    NB = 3
    NS = 3
    NG = 3
    Owner <- OwnChain
    Sets <- Ones
    Gen <- GenChain
    RollTo <- Cuts
    RollBy = "new"
    JoinRule = "held"
    CampaignRule = "held"
    GcRule = "fence"
    Wipes = 0
    b3 = b3
    roll3 = roll3
    a1 = a1
    roll2 = roll2
    c1 = c1
    a2 = a2
    noop = noop
    b2 = b2
    b1 = b1
    cmd = cmd
    a3 = a3

INVARIANT
    _inv

CHECK_DEADLOCK
    \* CHECK_DEADLOCK off because of PROPERTY or INVARIANT above.
    FALSE

INIT
    _init

NEXT
    _next

CONSTANT
    _TETrace <- _trace

ALIAS
    _expression
=============================================================================
\* Generated on Mon Nov 30 23:12:33 UTC 2026