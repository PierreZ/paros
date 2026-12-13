--------------------------------- MODULE MC ---------------------------------
(* The constants that a TLC configuration file cannot write. *)
EXTENDS Handover, TLC

Old == {"X", "Y", "Z"}
\* Two owners with two targets: replace X with W, or X and Y with W and V.
Two == << {"Y", "Z", "W"}, {"Z", "W", "V"} >>
\* One spare only: replace X with W, or hand the set over to itself.
One == << {"Y", "Z", "W"}, {"X", "Y", "Z"} >>
=============================================================================
