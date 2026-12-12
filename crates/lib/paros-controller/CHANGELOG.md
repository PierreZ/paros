# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.1] - 2026-12-12

### 📦 Other

- Judge that every change of the journal ends (C1) ([#1735](https://github.com/PierreZ/paros/pull/1735))
- Heal a stuck retire after a handover: core fix and controller rules ([#1715](https://github.com/PierreZ/paros/pull/1715))


## [0.2.0] - 2026-12-11

### 🚀 Features

- **paros-consensus**: Fix the rough edges a new driver meets ([#1645](https://github.com/PierreZ/paros/pull/1645))

### 🐛 Bug Fixes

- **controller**: A retirement never hides the replacement of a silent member ([#1589](https://github.com/PierreZ/paros/pull/1589)) ([#1635](https://github.com/PierreZ/paros/pull/1635))

### 🚜 Refactor

- **consensus**: Move the journal controller to paros-controller, remove zones (F1) ([#1622](https://github.com/PierreZ/paros/pull/1622))

### 📦 Other

- Remove the rejoin of a retired node and its incarnations (bundle M part 2) ([#1685](https://github.com/PierreZ/paros/pull/1685))
- Keep only the full-column grid, move a stalled round in the core, model the reconfigure guards ([#1682](https://github.com/PierreZ/paros/pull/1682))

