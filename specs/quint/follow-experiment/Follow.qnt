// The model follows the code: the walk writes the step it took in `ev`,
// and `follow` is the one action of Decree that `ev` names.
module Follow {
  import Decree.* from "./Decree"
  type Ev = { act: str, a: str, b: int, p: Promise, n: Nack, v: Vote }
  var ev: Ev
  pure val NONE: Ev = {
    act: "", a: "", b: 0, p: { acc: "", bal: 0, vbal: 0, vval: 0 },
    n: { bal: 0, promised: 0 }, v: { acc: "", bal: 0 },
  }
  action finit = all { init, ev' = NONE }
  action follow = all {
    any {
      all { ev.act == "Open", OpenAt(ev.b) },
      all { ev.act == "Prepare", PrepareAt(ev.a, ev.b) },
      all { ev.act == "Promised", PromisedAt(ev.p) },
      all { ev.act == "Nacked", NackedAt(ev.n) },
      all { ev.act == "Accept", AcceptAt(ev.a, ev.b) },
      all { ev.act == "Accepted", AcceptedAt(ev.v) },
    },
    ev' = ev,
  }
}
