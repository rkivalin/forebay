# AGENTS.md

## Project

forebay is a caching reverse proxy. It stands between a front proxy, which
terminates TLS, and the origins. It stores responses on disk as the
origin's headers allow, serves them from there, and keeps them across a
restart.

It is a prototype: a single Rust binary on tokio and hyper. `doc/design.md`
has the design and the milestones: read the relevant section before
changing behavior, and change it in the same commit when a decision
changes. A decision that it marks as open, or one that changes what it
says, is the operator's to make.

Its §13 is a list of ideas, not of decisions. Nothing from it is built
before its design is written into the sections above it.

Where the design is silent, RFC 9110, RFC 9111, RFC 5861 and RFC 9211 say
what forebay does with a request and a response. Where the design departs
from them, it says so, and the design holds.

## Layout

- `doc/design.md` is the design.
- The code is one crate, with the modules of §3 of the design. Each gets a
  line here when it exists, and so does every file that a change adds
  outside them.
- `src/main.rs` is the command line, with the hidden option that has the
  program compress for another forebay. For that it bounds the freed memory
  that glibc keeps, too. `src/lib.rs` is the library, which holds everything
  else, and the type of the clock and the version.
- `src/config.rs` reads the configuration file, and gives each route the
  upstream that it names.
- `src/server.rs` has the listener, on an address or on a socket that systemd
  hands over, that of the metrics, the connections of clients and the
  shutdown. It starts the jobs of `forms` with what the store found, and stops
  them. It checks a configuration, and reads that of a forebay that runs again.
  A test starts forebay with its `start`, or with a disk of its own.
- `src/route.rs` finds the route of a request, and that of the key of an
  object, and gives a route the label that the metrics have for it.
- `src/token.rs` reads the token of a purge from its file, and says whether a
  request has it.
- `src/policy.rs` decides whether a request is looked up, and under what
  key, which codings a fetch asks for, whether a response is stored, with
  which times, by which names of a `Vary` and as the form with which coding,
  which object of a key a request goes by, from the names and its values for
  them, what a miss says, by which bytes an object is named, what an object is
  at a given time, whether the conditions of a client match it or a response
  that is not stored, and with which headers it gets a 304 then, which objects
  forebay compresses, which form it makes next for one, which forms one keeps
  after a 304, which form of an object a request gets, if any, and with which
  headers, what happens to one that no form answers, which part of a body a
  request asks for and whether a file is near enough to it, what a looked-up
  request that is passed asks for, and what a response means to a fetch and to
  what is remembered of those that were not stored. It has the types of a form
  and of its content coding, too, and those of a list of names, of a variant and
  of what says which object is meant.
- `src/store.rs` has the cache directory: the file that marks it and holds
  its lock, the format of the object files, each of which holds the key of an
  object, the names and values of a variant, the origin's form, with or without
  a coding, and those that forebay made, the sequences of forms that a file may
  have, the one who writes an object, from a response or with some forms of
  another, and removes what its key cannot have next to it, the refresh of an
  object by an attribute of its file or by a copy, the one who writes
  a form and its addition to an object, those who read a form or a part of it,
  the removal of one object, of all that a key has and of an object that cannot
  be read, what a start finds and removes, also of variants that do not go
  together, which of the objects it gives that a function chooses, the eviction,
  for `size` and for free space, the reservation of what `room` has a place for,
  and the count of the objects that it removed, of the responses that had no
  room and of what the system refused.
- `src/index.rs` keeps in memory what is stored: the size of each object, its
  times, its quota, when it was last used, when a fetch for it last failed
  and why, and the numbers of its file, of its head and of its body, which
  tell whether it has changed, which objects are the variants of a key and by
  which names, those that must go when another is stored, and the order in
  which objects are evicted. It has the quotas with the sums of what counts
  to each, and the number that the name of a quota keeps over a reload. It
  knows which files were removed and are still open. It knows nothing of
  forms.
- `src/quota.rs` gives the quotas that the routes of a configuration name, each
  with its size, and scales and logs those that are too large for the cache.
- `src/room.rs` says whether there is room for a file: by the free space, by
  what is being written next to `size`, and by whether a write has just failed.
  It keeps what a full disk has refused, for which `store` evicts. It logs when
  storing stops for that and when it goes on. It has what the store asks of the
  disk, and its `script` is the disk that a unit test scripts.
- `src/upstream.rs` has the upstreams and their addresses. It says which
  routes share an upstream, and in which order a request asks the addresses of
  one, by the list or in turn and then the backups, without those that fail
  its probe. It keeps which of them are down, and tries to connect to those
  until it can. It says which upstreams share a probe, and what a reload keeps
  of the addresses and the probes. An address has what is counted of the
  requests to it. It opens the connections, those of the clients in `fetch`
  too, within the time that they have with the lookup.
- `src/resolver.rs` looks the name of an address up, once for all who need it at
  the same time, and keeps the addresses that it had last for when a lookup fails
  or is late. It leaves a name alone for a while that has none, and logs when a
  name cannot be looked up and when it can be again. Its `script` is the resolver
  that a unit test scripts.
- `src/probe.rs` has the probes: it sends them, says which are good, keeps
  whether an address fails one, and logs when that changes.
- `src/unstored.rs` keeps in memory what the responses that were not stored were
  for, by the key and the values of the request and with the time of each. It
  finds what is remembered of a request, whatever the lists of names are that
  the key has there, and forgets the oldest of too many.
- `src/fetch.rs` sends the requests to the upstreams, and has the fetch: one
  that the requests for an object share, next to those for other objects of the
  key. It asks for the codings that the request accepts and revalidates the
  object that is there, stores what comes, in the coding that it came with and
  as a variant by its `Vary`, or refreshes the object, and tells all who wait.
  What each of them gets goes by whether it has the values of the object and
  whether a form of the object answers it. The object that was there they get as
  the store has it by then. It says by which names a request goes
  that needs a fetch, whether the fetch for an object has a file to read, and
  whether a request is passed in place of waiting, by what `unstored` remembers.
  It gives `forms` what it stored and an object that has no form for a request.
  It has the purge too, which removes all that a key has, forgets what is
  remembered of it and cuts off the fetches that run for it. It logs a fetch
  that failed where no request has told of that.
- `src/forms.rs` makes the forms that the origin did not send: the queue of the
  objects, the two jobs, one for the identity forms and one for the Brotli
  forms, that take one at a time, the thread of the lowest priority, which
  decodes and does nothing else, the memory of the bodies that gave no form,
  and the count of the forms.
- `src/encoder.rs` has the process that compresses, from both sides. For
  forebay it starts one when `forms` has something to compress, gives it the
  body, checks what comes back and ends it when it has nothing to do or has
  failed. In that process it is all that runs: it lowers its own priority,
  ignores the signals to stop, and compresses what its standard input brings
  until that ends. A test runs that part in a thread.
- `src/websocket.rs` has the connections that carry a WebSocket: it copies the
  bytes of a client to an upstream and back until both have ended or one has
  failed, sets keepalive on both, and closes them all when forebay stops.
- `src/handler.rs` answers one request: from the object that its values for the
  names of the key give, fresh or stale, from a fetch, with a pass, also where
  no form of the object answers it or the response to one like it was not
  stored, or with a refusal. It looks the key up again when a fetch has stored an
  object for other values. It sends the form of an object that `policy` decides,
  the part of a body that the request asks for, or a 304 where its conditions
  match an object or a response that is not stored, adds `Cache-Status`, and logs
  the request, with what went wrong, and has it counted. It has a purge carried
  out for one who has the token. It holds the routes and the token, which a
  reload replaces, and puts the metrics together.
- `src/metrics.rs` has the types of what forebay counts, a counter and a
  histogram, what is counted of the requests to an address, by the store and of
  the forms, and what is counted of the requests of a route, which a reload keeps
  for a label that stays. It writes all metrics as the text of Prometheus, and
  answers the requests on their listener.
- `src/trouble.rs` has what goes wrong with a request or a fetch, with the words
  that the log has for it.
- `tests/forebay/` tests forebay as a whole, in one binary. `origin.rs` is
  the origin that a test scripts, `client.rs` one connection of a client,
  and `main.rs` starts forebay between the two, with a clock that the test
  moves and a cache directory of its own.
- `tests/program.rs` tests what only the program has: its command line, the
  socket that it is handed, its signals, its log and the process that
  compresses. It is the one test binary that starts processes.
- `examples/` has what a package of forebay installs: the systemd unit
  `forebay.service`, the unit `forebay.socket`, which holds the address for
  it where one enables that, and, for `systemd-sysusers`, the user that it
  runs as.
- `release/publish.sh` publishes a release, as "Releases" says.
- `.github/workflows/ci.yml` runs the checks below on GitHub.

## Build and test

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
shellcheck release/publish.sh
```

`cargo run -- --config forebay.toml` runs forebay with a configuration by
§4 of the design, such as the one in `README.md`. Without `--config` it
reads `/etc/forebay/forebay.toml`.

- A test waits for nothing: it moves the clock that forebay was handed
  (§3 of the design) and tokio's paused time.
- A test reaches no network but the loopback, and an origin in a test is a
  server that the test starts and scripts.

## Names

forebay is public, and anyone runs it on their own infrastructure. Nothing
from a real deployment or from another project may appear in code, tests,
examples, docs, comments or commit messages: no hostnames, domains,
addresses, account or organization names, internal tools or private issue
trackers. Use the domains reserved for examples, such as `example.com`,
addresses of the ranges reserved for documentation, such as `192.0.2.10`,
and made-up names instead.

The names below are the exception: they are the project's own and public
on purpose. Only the names listed are public: another repository of the
same account is not.

- `Roman Kivalin <roman@kivalin.dev>`, the maintainer, in the metadata of
  the package and in `LICENSE`.
- `rkivalin`, the maintainer's account on GitHub, and its repository
  `github.com/rkivalin/forebay`.

## Code

- Rust edition 2024 with the default `rustfmt` style. The four commands
  above pass before a commit.
- Use the terms of `doc/design.md` §2 in names and docs: upstream, object,
  key, fresh, stale, validator, revalidation, fetch, pass, hit, miss.
- Use American English in names, comments, docs and commit messages:
  `behavior`, `serialize`, `canceled`.
- Show sizes in SI units: 1 kB = 1000 bytes, 1 MB = 1000000 bytes. Write a
  power of 1024 with a binary prefix, as in `16MiB`, and never label it kB,
  MB or GB.
- Avoid code comments unless absolutely necessary. Where code exists only
  because of another program, such as a client or a front proxy that
  depends on it, name that program in a comment.
- Prefer documentation comments on public functions, types and constants.
  They describe the current state only (no history) and what the item does
  and how to use it, not how it is implemented.

## Commits

Conventional commits: `type(scope): summary`, e.g.
`feat(store): remove the files of another version at start`,
`fix(policy): count a lifetime below zero as zero`.

- `type` is one of `feat`, `fix`, `docs`, `refactor`, `perf`, `test`,
  `build`, `ci`, `chore`.
- `scope` is the module touched: `config`, `server`, `route`, `policy`,
  `store`, `index`, `room`, `upstream`, `resolver`, `probe`, `unstored`,
  `quota`, `fetch`, `forms`, `encoder`, `websocket`, `handler`, `metrics`,
  `token`. Reuse the scopes already in `git log`, and leave the scope out
  when a change spans several.
- The summary is imperative, starts in lower case, has no final period and
  keeps the whole line within 72 characters. It says what the commit does,
  not how.
- Add a brief body only for what would be hard to understand from the
  diff. It doesn't retell the diff or the history of the change.
- No `Co-Authored-By` or other attribution footer.

## Releases

A release is a signed tag, such as `v0.143`, and a GitHub release of it with
its notes and no files. A package is built from the source of the tag.

- The version is the base number, the first part of the version in
  `Cargo.toml`, which stays `N.0.0`, and the build number, the count of
  commits: `0.143`. The base number is 0 while forebay is a prototype. A
  build gets the version as `FOREBAY_VERSION`, which `--version` prints, and
  without it forebay prints the version in `Cargo.toml`. `main` stays
  linear, and a commit that a release tag reaches is never rewritten.
- `release/publish.sh --notes-file <file>` releases `main` as GitHub has it.
  It waits for CI to pass on the commit, whose workflow it knows by the file
  name `ci.yml`, signs the tag, whose message is the notes, pushes it and
  creates the GitHub release. A run that stops after the tag picks up from
  it, and needs no file then, but only while `main` is still that commit:
  run it again before anything else goes to `main`.
- It needs `gh` signed in, `jq`, and `gpg` with the key that signs the tag.
- There is no changelog file: the tags and the releases hold the notes.
- The notes are for one who runs forebay. They are a sentence that sums the
  release up, then `## Upgrading`, only where an installation has to do
  something, `## Features` and `## Fixes`, each a list with one short line
  for a change that a user notices and the short hashes of its commits in
  parentheses at the end of the line. The last line links to all commits
  since the release before.
- A package installs both units disabled, as forebay has no configuration until
  one is written. An enabled socket unit would start a forebay without one at
  the first connection.
