# The issues of `parosctl status --json`

Each level of `status` has `issues`: a list of what is wrong, and an empty list when
nothing is. Each issue is one object:

```json
{"message":"Node 10.0.0.4:4500 is DOWN. Start it again.","name":"node_down","node":"10.0.0.4:4500"}
```

- `name` says what is wrong. A script matches this. A name keeps its meaning: when the
  meaning must change, the name goes away and a new one comes.
- `message` is the line that a person reads. It can change at any time.
- `node` or `journals` says what the issue is about, and the table says which of the two a
  name has. `journals` lists every journal, also when the message names only the first ones.

A new version can add a name or a key, so a script passes over the ones that it does not
know. The order of the issues means nothing.

The state of the thing itself is in `state`, and an issue does not repeat it: `status node` of
a node that is down says `"state":"down"`, and has no issue for it. Use `state` to know how a
thing is, and `issues` to know why.

| Name | About | What it means |
| --- | --- | --- |
| `node_down` | `node` | The node does not answer. Start it again. |
| `node_new` | `node` | A new node answers at the address of a node that lost its disk. The cell did not take it yet. |
| `node_lost_disk` | `node` | The node lost its disk. For `status journal`: the tasks of the journal on it are gone. |
| `node_unknown` | `node` | Nobody could say if the node is up. It can be only slow. |
| `node_no_answer` | `node` | The node did not answer, and nobody could list the nodes of the cell. |
| `node_not_heard` | `node` | The node is up, and the controller of the cell does not hear it. The network between the two can be cut. |
| `node_in_other_cell` | `node` | The address is in another cell. When the node of this cell at that address is down, `status cell` has only `node_down`. |
| `tasks_lost_store` | `node` | The node is up, and tasks of the journal on it lost their store. |
| `controller_down` | `node` | The controller of the cell does not answer. Another node takes its place. |
| `journal_short` | `journals` | Each journal works, and a role of it is short of a task. |
| `journal_healing` | `journals` | Each journal works, and changes its members, or must. |
| `journal_stuck` | `journals` | Each journal works, and has no spare for a member that is down. |
| `journal_unavailable` | `journals` | No journal of the list works: too many tasks of one role are down or lost their store. |
| `journal_no_answer` | `journals` | No leader of these journals answered. |
| `journal_unknown` | `journals` | Nobody could say the state of these journals. |
| `writes_slow` | `journals` | Some writes to these journals are slow, because a replica or an unbatcher is down. |
| `no_spare_left` | `journals` | These journals cannot replace one more node that loses its disk. |
| `repair_waits` | `journals` | A controller of the journal waits. `controllers` of `status journal` says for what. |
| `roles_unknown` | `journals` | Nobody could say which nodes have the roles of these journals. For `status node`: which roles this node has in them. |
| `no_controller` | | The cell has no controller now. A create waits. |
| `controller_unknown` | | Nobody could say which node is the controller of the cell. |
| `create_waits` | | Too few nodes are up for a new journal. |
| `nodes_not_listed` | | Nobody could list the nodes of the cell. |
| `journals_not_listed` | | Nobody could list all the journals of the cell. |
| `cell_has_issues` | | Only for `status universe`: the cell has issues, and `status cell` says which. |

To print the nodes that are down:

```
parosctl status cell --json | jq -r '.issues[] | select(.name == "node_down") | .node'
```
