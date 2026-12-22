# parosctl

The command line of a parosd cell. The output has the style of `fdbcli`.

```
$ parosctl --cell 10.0.1.1:4500 create orders
The journal `orders' has been created

$ parosctl --cell 10.0.1.1:4500 list
  1. bills
  2. orders

$ parosctl --cell 10.0.1.1:4500 show orders
Journal `orders':
  Nodes                  - 10.0.1.1:4500, 10.0.1.2:4500, 10.0.1.3:4500
  Spare nodes            - none
  Matchmakers            - 10.0.1.1:4500, 10.0.1.2:4500, 10.0.1.3:4500
  Spare matchmakers      - none
  Controllers            - 10.0.1.1:4500, 10.0.1.2:4500, 10.0.1.3:4500

The cell booked these machines when it created the journal.
```

`--cell` takes several machines with commas between them. The variable
`PAROS_CELL` stands for it.

The crate is a library: it reads a command line, runs the command on a
`Client` of paros-client and answers the text to print. The program does not
exist yet. The example `cell_sim` of `crates/bin/parosd` runs the commands
under moonpool-sim.

## Limits

- `show` prints what the cell booked at the birth of the journal. It does not
  know which spares replaced a member.
- The commands `init`, `status`, `write` and `read` do not exist yet.
