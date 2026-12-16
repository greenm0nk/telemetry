# Contributing

Issues are welcome. Code pull requests aren't accepted, for the reason below.

## Issues

Open an issue for a bug, a question or an idea. For a bug, include your OS and chip (x86-64, or ARM such as Apple silicon), the prototype, and the command you ran with its output.

Leave out passwords and tokens: never paste a token file, or anything read from a checkout's secrets volume, named after the checkout's folder, plus `-secrets`: `telemetry-secrets` in a checkout in `telemetry/`. Trim your user name from paths if you'd rather not share it. Report a security problem privately, as [SECURITY.md](SECURITY.md) says, not in an issue.

## Why code pull requests aren't accepted

Each release from a source repository replaces the tree here, so a pull request merged here would be overwritten by the next one. An idea from an issue or a pull request can still be carried into the source by hand, and credited.

```mermaid
flowchart LR
  src["Source repository"] -->|"each release replaces the tree"| here["This repository"]
  here -->|"issues and pull requests"| ideas["Ideas, carried over by hand and credited"]
  ideas --> src
```
