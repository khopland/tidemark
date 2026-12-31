# Tidemark

Reads feeds on several nodes, with the position in Postgres. Java 25 and Maven. Start with [docs/design.md](docs/design.md).

## Commands

```bash
mvn install -DskipTests                                              # build, with Node for the page of Studio
mvn install -DskipTests -DskipFrontend                               # without it: the page stays as last built, or is left out
mvn -pl tidemark-test surefire:test -Dtest=FailoverTest              # one test, after the build
mvn install -Dtidemark.test.forks=3                                  # all tests
mvn install -Dembedded-postgres-binaries.version=15.20.0             # on the oldest Postgres
```

Tests that need a database are in `tidemark-test`, also those of the core. Those that need a Kafka broker start one in Docker, and
are skipped without it.

The page of Studio is React, in `tidemark-studio/frontend`. `npm test` there tests it. To work on it, run `StudioDemo` (its Javadoc
says how) and `npm run dev`, which reloads the page as you change it.

## Rules

- **The core depends on nothing but the Postgres driver, SLF4J and JSpecify.** Jackson is optional.
- **No stored procedures.** Logic is Java plus plain SQL, one statement per file in `sql/`.
- **Fence every change of a turn** on its lease, and moves of the position on `version` too.
- **Never hold a connection while a source is read.**
- **SQL names the columns it reads**, never `*`, so that a new column doesn't break nodes that run.
- **Scripts in `schema/` don't change once released.** They can run twice, and nodes of the version before must go on working.
- **A changed statement?** See `FeedStatementPlanTest`. **Leases or retries?** `FailoverTest` and `ManyNodesTest`.
- **Tests never sleep for a fixed time** when they can wait for an outcome or use `FeedTester.advanceClock`.
- Never SIGKILL an embedded Postgres: on macOS it keeps its shared memory.
- **The page of Studio is one file** that needs no other, since Studio isn't told where it is mounted. It shows what comes from the
  feeds as text only.
- **A new module** goes in the parent's `dependencyManagement` and in `tidemark-bom`.
- User-visible changes go in `CHANGELOG.md` under `[Unreleased]`, and in `docs/`.
