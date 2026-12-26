# forebay

forebay is a caching reverse proxy. It stands between a front proxy, which
terminates TLS, and the origins. It stores responses on disk as the
origin's headers allow, serves them from there, and keeps them across a
restart.

It is a prototype and **not ready for use**. It caches, with the first two
of the three milestones of [doc/design.md](doc/design.md) and the eviction
of the third:

- It stores the response to a GET where the headers of the origin allow it
  and say for how long, and answers from the object while that is fresh, also
  after a restart.
- Many requests for one missing object cost the origin one request, and every
  client gets the body while it arrives.
- It asks the origin whether a stale 200 still stands when that has an
  `ETag` or a `Last-Modified`, and keeps the body when the answer is a 304.
- With `stale-while-revalidate` a client gets a stale object at once while
  forebay asks the origin, and with `stale-if-error` it gets one when the
  origin fails. After a failure forebay does not ask for that object again
  for 10 seconds, as long as it may be served stale.
- A client that has the object already, by its `If-None-Match` or
  `If-Modified-Since`, gets a 304.
- When the object files together pass `size`, it removes objects until they
  are at nine tenths of it: first those past their keep time (§6 of the
  design), then the ones that were used longest ago. A file that is still
  being written does not count, so the disk needs some room above `size`.
- A `Cache-Status` header (RFC 9211) in each response of an origin and a
  field in the log say what the cache did.

It lacks the rest of the third:

- No purge: a `PURGE` gets a 405.

A client that asks for a part of an object, with `Range`, gets the whole.

## Try it

forebay is built with a current stable Rust:

```sh
cargo build --release
```

A configuration names the address to listen on, the directory of the cache
with its size, and at least one route with its upstream:

```toml
listen = "127.0.0.1:6081"

[cache]
dir = "/var/cache/forebay"
size = "5GB"

[[route]]
host = "www.example.com"
upstream = "192.0.2.10:8080"

[[route]]
host = "files.example.com"
path = "/pub/"
upstream = "192.0.2.11:8080"
```

forebay makes the directory if there is none, and writes a file
`forebay_marker` into it, which marks it as a cache. Its other files are
under `objects/` and `tmp/` there. A start removes everything under `tmp/`,
and every file under `objects/` that is not an object or is one past its
keep time.

So that a wrong `dir` costs no other program its files, forebay does not
start on a directory that has anything in it and no file `forebay_marker`,
and leaves it as it is. When it is the right one, such as a file system of
its own with a `lost+found`, write an empty file into it:

```sh
touch /var/cache/forebay/forebay_marker
```

forebay holds a lock on that file while it runs, so a second one does not
start on the same directory.

The first route that matches takes a request, and a request that no route
takes gets a 404. §4 of the design has the rest.

With that in `forebay.toml`, and an origin of yours as the upstream:

```sh
target/release/forebay --config forebay.toml
curl -i -H 'Host: www.example.com' http://127.0.0.1:6081/
```

It logs a line for each request on standard error. SIGTERM or Ctrl-C
stops it once the requests in progress have finished.

## License

MIT, see [LICENSE](LICENSE).
