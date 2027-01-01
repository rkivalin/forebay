# forebay

forebay is a caching reverse proxy. It stands between a front proxy, which
terminates TLS, and the origins. It stores responses on disk as the
origin's headers allow, serves them from there, and keeps them across a
restart.

It is a prototype and **not ready for use**. It has the seventeen milestones of
[doc/design.md](doc/design.md):

- It stores the response to a GET where the headers of the origin allow it
  and say for how long, and answers from the object while that is fresh, also
  after a restart.
- Many requests for one missing object that accept the same content codings cost
  the origin one request, and every client gets the body while it arrives.
- It asks the origin whether a stale 200 still stands when that has an
  `ETag` or a `Last-Modified`, and keeps the body when the answer is a 304.
- With `stale-while-revalidate` a client gets a stale object at once while
  forebay asks the origin, and with `stale-if-error` it gets one when the
  origin fails or has not answered after 15 seconds, in place of which a route
  may have a `late_after` of its own. After a failure forebay does not ask for
  that object again for 10 seconds, as long as it may be served stale.
- A client that has the object already, by its `If-None-Match` or
  `If-Modified-Since`, gets a 304. A response that is not stored answers these
  too, for the request that had forebay ask the origin.
- A client that asks for one part of a 200, with `Range`, gets it from the
  file of the object, also while that is written. When the part begins more
  than 8 MB beyond what is there, or when it is counted from the end and
  nothing is there, forebay asks the origin for that part alone and does not
  store it. A request for several ranges gets the whole.
- It asks the origin for Brotli and gzip where the client accepts them, and
  stores a compressed response as it came. After that it makes a form without a
  coding from it, of up to 100 MB and no more than a tenth of `size`, unless its
  `Cache-Control` has `no-transform`. Until that is there, a request of a client
  that does not accept the coding goes to the origin, and its response is not
  stored.
- It compresses what it stores with Brotli where that is worth it: a 200 of
  1 kB to 100 MB that is text, JavaScript, JSON, XML, SVG, WebAssembly or a TTF
  or OTF font, unless its `Cache-Control` has `no-transform`. The Brotli form is
  made after the response is stored, and once it is there a client that accepts
  `br` gets it if it is the smaller one, with the `ETag` of the origin made weak
  and, like everyone who gets the object, with `Vary: Accept-Encoding`. forebay
  compresses in a second process, `forebay-encoder`, which it starts when there
  is something to compress. There is no setting for any of this. §5 and §8 of
  the design have the rest.
- It makes no gzip form. A client that accepts only gzip, or that comes before
  the Brotli form is made, gets an uncompressed response unless the origin
  compressed it in a way that the client accepts. The front proxy may compress
  those.
- Where the `Vary` of a response names headers of the request, other than
  `Accept-Encoding` and `Host`, each value of them has its own copy, which
  answers only the requests with that value. forebay keeps at most 32 of them for
  a URL, those that were used last, and a purge removes them all. It stores none
  that could only be revalidated, such as one with `no-cache`.
- It stores no response whose body is larger than a tenth of `size`. Such a
  body without a `Content-Length` is still written to the disk to its end,
  and removed then.
- When the object files together pass `size`, it removes objects until they are
  at nine tenths of it: first those past their keep time (§6 of the design),
  then the ones that were used longest ago. While responses are written, all
  files together may have up to about a fifth more than `size`. A response that
  is written counts with its whole length, so a few large, slow ones may stop
  storing until they end.
- It leaves 500 MB of the file system of the cache free, or what `min_free`
  says, and removes objects for that too. A response that there is no room for
  is passed on and not stored ([below](#when-the-disk-is-full)).
- Routes may share a `quota`, space of the cache that their objects are sure of
  while others store much ([below](#share-the-cache-by-quotas)). Objects whose key
  no route takes any more go before all others but those past their keep time,
  from the next start on.
- An upstream may have more than one address, and another answers when the
  first is down. With `order = "turns"` the addresses share the requests, and
  those of `backup` are asked only after all others.
- An upstream may have a `probe`, a path that forebay asks each address for by
  itself. An address that does not answer it well gets no requests to that
  upstream until it does.
- Several routes may share an upstream by its name, with its turns and its
  probe.
- A route may have a `lifetime`, for how long a 200 is fresh that does not say
  so itself. With `"0s"` such a response is stale at once. It is stored if it
  has an `ETag` or a `Last-Modified` or may be served stale, and unless it is
  served stale a request for it asks the origin: whether it still stands, or
  for all of it again where it has neither.
- A route may have a `stale_while_revalidate` and a `stale_if_error`, for how
  long a response may be served stale whose `Cache-Control` has no directive
  of that name. They change nothing for one that forbids it, with `no-cache`,
  `must-revalidate`, `proxy-revalidate` or `s-maxage`. With either key
  forebay also stores a response without an `ETag` or a `Last-Modified` that is
  stale as it arrives, such as one with `max-age=0`.
- A change of these three holds for what is stored or refreshed after it. Give
  them only to a route whose responses are the same for everyone, or whose
  `Vary` names what they depend on: a page made for the `Cookie` of one reader
  whose `Vary` does not name it can be stored and served to the next.
- A route may have a `head_timeout` of more than 5 seconds, for how long the
  head of a response has to arrive, and a `body_timeout`, for how long a body
  may stand still. Each is 60 seconds otherwise, and holds for every request of
  the route, also one that forebay only passes on. The time of the head counts
  from when the request began or its body last moved, so looking up a name and
  opening the connection are in it.
- A route may take only the paths that end with a `suffix`, so that the files
  of a host that never change have another `lifetime` than the rest.
- With `host = "address"` each address of an upstream gets its own host as
  `Host`, with the port unless that is 80, and not that of the request. It is
  for servers of others, each known by a name of its own.
- When a response is not stored, the requests like it that find no object are
  passed at once for 60 seconds, without waiting for one another: those for the
  same URL with the same values of the headers that its `Vary` names. After that
  one request finds out whether the response is stored now. There is no setting
  for this.
- It carries a WebSocket over HTTP/1.1: once the origin has agreed to one, it
  copies the bytes in both directions until both sides have closed, for 10
  seconds at most after the first, or until one has been gone for about 2
  minutes. No timeout of a route holds after the switch, however long nothing
  is said. The front proxy has to send `Connection` and `Upgrade` on.
- A `PURGE` with a token removes an object ([below](#purge)).
- A `Cache-Status` header (RFC 9211) in each response of an origin and a
  field in the log say what the cache did.
- It tells Prometheus what it does, on a listener of its own
  ([below](#metrics)).

## Try it

forebay is built with a current stable Rust:

```sh
cargo build --release
```

A configuration names the address to listen on, the directory of the cache
with its size, and at least one route with its upstream. This one has more:

```toml
listen = "127.0.0.1:6081"

[cache]
dir = "/var/cache/forebay"
size = "5GB"

[quota.sites]
size = "1GB"
max_object = "20MB"

[metrics]
listen = "127.0.0.1:6082"

[upstream.www]
address = ["192.0.2.10:8080", "192.0.2.20:8080"]
order = "turns"
backup = "192.0.2.30:8080"
probe = "/health"
probe_interval = "5s"
probe_host = "www.example.com"

[upstream.mirrors]
address = ["mirror.example.net:80", "mirror.example.org:80"]
host = "address"
probe = "/health"
probe_interval = "60s"

[[route]]
host = "www.example.com"
upstream = "www"
quota = "sites"

[[route]]
host = "files.example.com"
path = "/pub/"
upstream = "192.0.2.11:8080"
quota = "sites"

[[route]]
host = "mirror.example.com"
suffix = [".tar.zst", ".tar.zst.sig"]
upstream = "mirrors"
lifetime = "365d"

[[route]]
host = "mirror.example.com"
upstream = "mirrors"
lifetime = "0s"
stale_if_error = "1d"
late_after = "8s"
```

The listener is not for the internet: let nothing but the front proxy reach it.

forebay makes the directory if there is none, and writes a file
`forebay_marker` into it, which marks it as a cache. Its other files are
under `objects/` and `tmp/` there. A start removes everything under `tmp/`,
and every file under `objects/` that is not an object or is one past its
keep time.

Put the directory on a file system with extended attributes, such as ext4 or
XFS: a 304 is then stored without a copy of the body.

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

The `upstream` of a route is the name of an `[upstream.NAME]`, which several
routes may name, or an address or a list of them written out, for an upstream
that needs nothing but that. A name has only ASCII letters, digits, `-` and `_`.

The `address` of an upstream is one or a list of them, for servers that give
the same answers. A request goes to the first address of the list that is up,
or with `order = "turns"` to the one after that of the last request to the
upstream. The requests of one client reach every address then, so leave the key
out where a server keeps a session in its own memory. A request goes on to the
next address when the connection does not open within 5 seconds, and a GET or a
HEAD without a body also when the answer is a 502, 503 or 504. After the list
it goes on to the addresses of `backup`, one or a list of them, in their order.

An address is down once it refused a connection, could not be reached or left
one without an answer for 5 seconds. It gets no requests until forebay can
connect to it again, which it tries 2 seconds after each connection that
failed.

An address may have a host name, which is looked up for each new connection,
within the 5 seconds. When the resolver fails or takes more than 2 seconds,
forebay connects to the IP addresses that the name had last. The log says when
a name cannot be looked up and when it can be again.

A server may take connections and no longer answer them well. With a `probe`
forebay sends a GET for that path to every address of the upstream, every 10
seconds or as often as `probe_interval` says. After two in a row without a
status from 200 to 399 within 5 seconds the address gets no requests to the
upstream, and the first good one puts it back. Until then it gets one every 2
seconds, or sooner by a shorter `probe_interval`. The log says both. When no
address is left, a request that needs one gets a 502 or a stale object. The
probe needs a `probe_host`, which it has as its `Host`, unless the upstream has
`host = "address"`. §7 of the design has the rest.

With that in `forebay.toml`, and an origin of yours as the upstream:

```sh
target/release/forebay --config forebay.toml
curl -i -H 'Host: www.example.com' http://127.0.0.1:6081/
```

It logs a line for each request on standard error. SIGTERM or Ctrl-C
stops it once the requests in progress have finished. It does not wait for
connections that carry a WebSocket.

### Share the cache by quotas

Without a quota the object that was used longest ago goes first, whoever it is
of, so a route with many large files may push out everything else. In the
configuration above the first two routes share the quota `sites`: while what
they store is together no more than 1 GB, none of it goes to make room for the
mirror.

A quota is a floor and not a limit. Its routes may fill the rest of the cache too
while nothing else needs it. What they have beyond the quota goes by its last
use, as everything else does, so the files of an old version of a site go by
themselves. An object above `max_object` does not count to the quota and gets
nothing from it. It is the size of the file with all its forms.

The quotas together get at most 80% of `size` of `[cache]`. forebay scales them
down where they are larger, and the log says so. When the disk runs short the
objects within a quota go too, after all others.

## Run it as a service

[examples/](examples) has the files that run forebay under systemd:
`forebay.service` is the unit, `forebay.socket` can hold the address for it
([below](#restart-without-refusing-a-connection)), and `forebay.sysusers`,
installed as `/usr/lib/sysusers.d/forebay.conf`, describes the user and the
group `forebay` that it runs as. The unit expects

- the binary at `/usr/bin/forebay`,
- the configuration at `/etc/forebay/forebay.toml`, which `forebay` may
  read,
- the cache in `/var/cache/forebay`, which systemd makes. A comment in the
  unit says what a cache elsewhere needs.

A unit of your own needs `OOMPolicy=continue`, as this one has. Without it
systemd stops all of forebay when the kernel kills the process that compresses
for want of memory.

A token file for the [purge](#purge) has to be readable by the group
`forebay`: owned by `root:forebay`, with the mode 0640.

### Change the configuration without a restart

On SIGHUP forebay reads its configuration and the token of a purge again. As
a service it gets the signal with

```sh
systemctl reload forebay
```

The upstreams, the quotas, the routes and `[purge]` of the new file hold for
every request from then on. What is in progress ends by the old ones, and a
request that joins a fetch from before gets its response. An object keeps its
quota, by the name of that, until the next request for it or the next start.
Another `listen`, `[cache]` or `[metrics]` needs a restart: forebay refuses a
file that has one, and all of it.

Before the signal the unit checks the file:

```sh
forebay --check --config /etc/forebay/forebay.toml
```

So the reload fails, and nothing changes, when the file has an error or the
token cannot be read. The check does not know with what forebay was started:
that a file has another `listen`, `[cache]` or `[metrics]`, only the log says.

### Restart without refusing a connection

With `listen` in the configuration, nothing listens between a stop of forebay
and its next start, and connections are refused. With `forebay.socket`
systemd holds the address, and a connection of that time waits for the next
forebay. To change over, take `listen` out of the configuration, give the
socket unit your address as its comment says, and run

```sh
systemctl stop forebay
systemctl enable --now forebay.socket
systemctl start forebay
```

`systemctl restart forebay` then refuses no connection. As without the
socket, a stop closes a connection that forebay has taken and that waits
without a request or carries a WebSocket.

A connection also starts a forebay that is stopped, so stop both units to
keep it down:

```sh
systemctl stop forebay.socket forebay
```

When forebay fails to start several times in a row, systemd gives up on both
units, and both have to be started again.

### When the disk is full

forebay keeps some of the file system that has the cache free: 500 MB, or what
`min_free` in `[cache]` says, as in `min_free = "2GB"`. With `"0"` it leaves
nothing free. On a small file system it has to be lower: where it is not below
the size of the whole file system nothing is ever stored, and a start says so
in the log. When something else fills the disk, the cache shrinks, down to
nothing if it must, and grows again later.

A response that there is no room for reaches its clients all the same. It is not
stored, and its `Cache-Status` has `detail=no-room`. The log has a line when
storing stops, with the reason, and one when it goes on.

A response without a `Content-Length` does not say how much room it needs. A
very long one can still use up what is kept free, and then fill the disk. When
a write fails, the clients that read that response lose their connection, and
forebay stores nothing for 10 seconds. After that it removes some objects, as
the disk may be full in a way that the free space does not show, such as by the
number of its files.

## Metrics

With `[metrics]` forebay has a second listener, which gives Prometheus the
metrics:

```sh
curl http://127.0.0.1:6082/metrics
```

They count the requests of each route by what the cache did, those to each
address of an upstream, and what is in the store, in each quota and in work. §10
of the design lists them all.

They name the hosts of the routes and the upstreams with their addresses, and
the listener asks for no token and has no TLS. So give it the loopback address
or that of a private network, and not one that the front proxy passes on.

## Purge

forebay removes an object when it is asked to with a token. The token is in a
file of its own, on one line, and has only visible ASCII without a space.
Whoever reaches the listener, also through the front proxy, may try one, so
make it long and random:

```sh
(umask 077 && openssl rand -hex 32 > purge-token)
```

The configuration names the file, which forebay has to be allowed to read:

```toml
[purge]
token_file = "/etc/forebay/purge-token"
```

forebay reads it when it starts and when it reads the configuration again. It
does not start when it finds no token there.

This removes the object that a GET for the same host, path and query is
answered from, or all of them where a `Vary` made several, and no other:

```sh
curl -i -X PURGE -H 'Host: www.example.com' \
  -H "Authorization: Bearer $(cat purge-token)" \
  'http://127.0.0.1:6081/a?b=c'
```

The answer is a 204, whether there was an object or not, a 403 without the
right token, a 405 when the configuration has no `[purge]`, and a 500 when
the object cannot be removed. A fetch that runs for the URL at that moment
still answers those who wait for it, and stores nothing. §9 of the design
has the rest.

## License

MIT, see [LICENSE](LICENSE).
