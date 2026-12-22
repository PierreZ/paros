# parosctl

The command line of a parosd cell. The output has the style of `fdbcli`.

```
$ parosctl --cell 10.0.1.1:4500,10.0.1.2:4500,10.0.1.3:4500 init
Machines:
  10.0.1.1:4500          - ready
  10.0.1.2:4500          - ready
  10.0.1.3:4500          - ready

The cell is ready

$ parosctl --cell 10.0.1.1:4500 tenant create acme
The tenant `acme' has been created

$ parosctl --cell 10.0.1.1:4500 tenant list
  1. acme

$ parosctl --cell 10.0.1.1:4500 create acme/orders
The journal `acme/orders' has been created

$ parosctl --cell 10.0.1.1:4500 list acme
  1. acme/bills
  2. acme/orders

$ parosctl --cell 10.0.1.1:4500 show acme/orders
Journal `acme/orders':
  Nodes                  - 10.0.1.1:4500, 10.0.1.2:4500, 10.0.1.3:4500
  Spare nodes            - none
  Matchmakers            - 10.0.1.1:4500, 10.0.1.2:4500, 10.0.1.3:4500
  Spare matchmakers      - none
  Controllers            - 10.0.1.1:4500, 10.0.1.2:4500, 10.0.1.3:4500

The cell booked these machines when it created the journal.

$ parosctl --cell 10.0.1.1:4500 status
Configuration:
  Members per journal    - 3
  Spares per journal     - 2

Cell:
  Machines               - 5 (1 does not answer)
  Controller             - 10.0.1.3:4500
  Fault tolerance        - 1 machine

Journals:
  Tenants                - 1
  Count                  - 1
  Health                 - Healthy
  Fewest spares left     - 1

The cell is available. 1 machine needs attention:
  10.0.1.4:4500 does not answer
```

`status` needs one machine that answers, and no controller. A fact that it could
not read prints as `unknown`. `status details` adds one line for each machine
and one for each journal. A machine or a journal that does not answer costs some
seconds, 16 journals at the same time.

`--cell` takes several machines with commas between them. The variable
`PAROS_CELL` stands for it.

`init` forms the cell from the machines that `--cell` names, and the operator
runs it one time. Name every machine. When the command stops in the middle, run
it again with the same machines: it goes on with the plan that it gave.

A journal is always `tenant/journal`.

The program prints the text on stdout, or `ERROR:` and the reason on stderr with
code 1. It listens, because a journal sends its answers to the address of the
client: with machines on other hosts, give `--listen` an address of this host
that they can call. The default is a free port of `127.0.0.1`.

The library holds everything but the process: `program::run` takes the
providers of moonpool from its caller, so a simulation runs the same program.
The example `cell_sim` of `crates/bin/parosd` runs the commands
under moonpool-sim.

## Limits

- `show` prints what the cell booked at the birth of the journal. It does not
  know which spares replaced a member.
- The commands `write` and `read` do not exist yet.
- `status` reads the members in force of a journal, and the two journals of the
  cell from the plan. It does not know the spares that replace a lost machine
  (#1912, new spares).
- `status` prints no metrics.
