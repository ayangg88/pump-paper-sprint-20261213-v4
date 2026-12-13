# Pump Paper Sprint 20261213 v4

![make.fun](https://make.fun/badge/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c.svg)
![reward](https://make.fun/badge/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c/ayangg88/pump-paper-sprint-20261213-v4/reward.svg)

A paper-trading bot for the pump.fun sprint replay. It looks for seasoned
coins that have dipped meaningfully from their peak while recent buy flow
still strongly outweighs selling, and probes those with a small entry sized
off the curve's real reserves. Open positions are then built up with
pipelined adds that must pass a flow gate (or a dip-reload check after the
position has earned a mark), never chasing past a gain cap and never
exceeding a stake limit derived from book equity — cash plus position cost,
never the mark. Near the graduation door it harvests most of the position,
and all exits (stop, trailing, stall, flow collapse, harvest) are split
into small chunks so each sell stays tiny relative to real reserves.
A filler guardrail keeps a minimum pace of activity if real entries run dry,
using only tiny probes that are closed again quickly.

Paper only: no real funds, no network, deterministic. Run with
`python3 main.py`, speaking JSON lines (hello / batch / reply / done) over
stdin and stdout.

Referral: ye9vf8mj
