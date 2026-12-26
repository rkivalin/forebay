# forebay

forebay is a caching reverse proxy. It stands between a front proxy, which
terminates TLS, and the origins. It stores responses on disk as the
origin's headers allow, serves them from there, and keeps them across a
restart.

It is a prototype, and **it does not cache yet**: it reads its
configuration, finds the route of a request and passes the request to the
upstream of that route. A request that does not name its host is not
passed and gets a 400, and a `PURGE` gets a 405.
[doc/design.md](doc/design.md) has the design, with the milestones.
Nothing of it is ready for use.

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

`cache` has to be there, but nothing uses it yet: forebay does not create
the directory. The first route that matches takes a request, and a request
that no route takes gets a 404. §4 of the design has the rest.

With that in `forebay.toml`, and an origin of yours as the upstream:

```sh
target/release/forebay --config forebay.toml
curl -H 'Host: www.example.com' http://127.0.0.1:6081/
```

It logs a line for each request on standard error. SIGTERM or Ctrl-C
stops it once the requests in progress have finished.

## License

MIT, see [LICENSE](LICENSE).
