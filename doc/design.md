# Design

forebay is a caching reverse proxy. It stands between a front proxy,
which terminates TLS, and the origins. It stores responses on disk as the
origin's headers allow, serves them from there, and keeps them across a
restart.

A forebay is the pool at the intake of a mill or a turbine: water held
ready, close to where it is used.

§3 to §11 describe the prototype, and §12 splits it into milestones. §13
lists what may come later: those are ideas, not decisions, and each is
designed when its turn comes. A paragraph marked **Open** is not decided.
Everything else is, and a change to it is made here first.

## 1. Goals

- A stored response survives a restart and a crash of forebay, and an
  upgrade that keeps the format of its files.
- The origin's headers decide what is stored and for how long, by RFC 9111
  and RFC 5861. A configuration that names a listener, a directory with
  its size and an upstream is complete. A route may give a lifetime, and a
  time to serve stale, only where the origin gives none.
- A client does not wait for the origin where the headers allow a stored
  response in a coding that it accepts, a stale one included, and an origin
  that fails does not take away what the cache may still serve.
- Many requests for one missing object that accept the same codings cost
  the origin one request.
- The path of a hit stays short. The prototype is not tuned, but it makes
  no choice that tuning would have to undo.

The prototype speaks plain HTTP/1.1 to a front proxy that it trusts. It
does not terminate TLS, and it is not for a listener that the internet
reaches.

## 2. Terms

- The **upstream** of a route is the origin that it sends requests to. It
  has one **address** or several: servers that give the same answers.
  Several routes may share one upstream, by its **name** (§4).
- A **probe** is a GET that forebay sends to an address by itself, to learn
  whether the server there answers well.
- An **object** is a stored response. Its **key** is what a request must
  share with it to be answered by it.
- A **variant** is an object that a request must share more with: the
  **values** that the request has for some of its headers. Those headers are
  the **names** of the variant, and the `Vary` of the response gives them
  (§6). A key has either one object without names or variants by one list of
  names.
- The object of a request is the variant for the values of the request where
  its key has variants, and the object without names where it has none,
  whether that object is there or not. What is said here of an object holds
  for a variant.
- A **form** is the body of an object in one content coding or without one.
  The **identity form** is the one without, and a form with a coding is any
  other. The **origin's form** is the one that the origin sent: the
  identity form, or one with gzip or Brotli (§6). It is the first in the
  file, and forebay made every other.
- An object is **fresh** until a time that its headers give, or its route
  where they give none, and **stale** after it.
- A **validator** is the `ETag` or `Last-Modified` of an object. A
  **revalidation** asks the upstream whether the object still stands, and
  a 304 says that it does.
- A **quota** is space of the cache that the objects of a group of routes are
  sure of (§8). The sizes of the files that **count** to it are compared with
  it, and the objects that count to none are the **remainder**.
- A **fetch** is a request to the upstream whose response may be stored.
- A **pass** is a request that goes to the upstream and back with no part
  of the cache involved.
- A **hit** is answered from an object, and a **miss** has none to be
  answered from, or one that has no form for it (§5).

## 3. Architecture

One binary and one crate: tokio, hyper 1 with hyper-util for the server
and for the client to the upstream, serde with toml, clap, tracing.

```
config    the TOML file
server    the listener, the hyper service, what is known of a connection
route     which route a request takes
token     the token of a purge: its file, and whether a request has it
policy    the rules of RFC 9111 as functions: no I/O, the time is an argument
store     the object files
index     what is stored, in memory: times, sizes, variants, eviction
quota     the quotas that the routes name, scaled to the cache (§4)
room      whether there is room for a file, on the disk and next to `size` (§8)
upstream  the addresses of the upstreams, their order, which of them are down
resolver  the lookup of a name, and the addresses that it had last (§7)
probe     the probes: when one is sent, and which addresses fail them
unstored  which requests had a response that was not stored, in memory (§7)
fetch     requests to the upstream, shared by the requests for an object
forms     the forms that the origin did not send: the queues and the jobs (§8)
encoder   the process that compresses, and the bytes to it and back (§8)
websocket the bytes between a client and an upstream that speak WebSocket (§7)
handler   one request, from the route to the response
metrics   the numbers that forebay keeps of its work, and their text (§10)
trouble   what goes wrong with a request or a fetch, as the log has it (§10)
```

Two rules shape the rest.

**A client reads a cacheable response from the store, never from the
upstream connection.** A fetch is a task of its own. It writes a file, and
every client that wants the object, and that the form in the file answers
(§5), follows it as it grows, the first as much as the tenth. So a miss, a
miss that joins another and a revalidation in the background are one path.
The only other path is the pass, which a response that may not be stored
takes too (§7).

**A decision is a value.** The rules are functions of `policy`, and
`handler`, `fetch` and `forms` act on what they return. Two of them are the
ones that a setting of a route, and later a script, will change. One takes a
request and says whether it is looked up or passed, and under what key. The
other takes a request and a response and says whether the response is
stored, by which names and values, when it was born and the four times of
§6. The rest say what an object is at a given time, whether a client's
conditions match it, which part of it a request asks for and whether a file
is near enough to that part, which codings a fetch asks for, what a response
means to it and to what is remembered of those that were not stored, which
objects forebay compresses, which forms an object is to have, which form a
request gets, and what headers a form has. A setting or a script changes a
decision and never the code that acts on it. The first such settings are the
`lifetime` of a route and its two times to serve stale (§4), which the
decision on a response takes.

The time comes from a clock that is handed in. A test moves it by a month
without waiting. The disk is handed in too: what is free on it, the
reservation, the writes and the syncs. A test has it full without filling one.

`server` gives `handler` a request and what it knows of the connection:
the peer's address and whether the listener is trusted. Another kind of
listener would give the same.

## 4. Configuration

```toml
listen = "127.0.0.1:6081"

[cache]
dir = "/var/cache/forebay"
size = "5GB"

[quota.sites]
size = "1GB"
max_object = "20MB"

[purge]
token_file = "/etc/forebay/purge-token"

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

- `listen` is the address that forebay listens on. It is left out where
  systemd hands forebay a socket (§10), and forebay listens there. A
  configuration with `listen` where there is such a socket is refused, and
  so is one without it where there is none: one place says where forebay
  listens.
- forebay reads the file at its start, and again when it is told to (§10).
  The upstreams, the quotas, the routes and `[purge]` are then those of the
  new file. `listen`, `[cache]` and `[metrics]` are of the start, and a file
  that has them otherwise is refused whole when it is read again.
- A route matches on `host`, compared whole, without a port and without
  regard to case, on `path` as a prefix, on `suffix` as an end, or on any
  of them together. `suffix` is one text or a list of them, and the path
  must end with one. `path` and `suffix` are compared with the path as it
  came, with regard to case and without the query. A route with none of
  the three takes every request. The first route in the file that matches
  takes the request, and a request that no route takes gets a 404.
- `upstream` of a route is the name of an `[upstream.NAME]`, one address, or
  a list of addresses. An address has a port and so a colon, and a name has
  none: a text without a colon is a name, and a list has addresses only.
  Routes that name the same upstream share it, its turns too (§7). A route
  with addresses written out has an upstream of its own, with the defaults of
  all that follows and without a probe.
- An `[upstream.NAME]` has the addresses of an upstream and what holds for
  them, whichever route names it. Its name has one or more ASCII letters,
  digits, `-` and `_`, with regard to case. A route that names an upstream
  that the file does not have is refused. An upstream that no route names is
  checked as any other, and otherwise forebay does nothing with it.
- `address` of an upstream is one address or a list of them, and is required.
  An address is a host name or an IP address with a port, spoken to in plain
  HTTP/1.1 over connections that are kept and reused. A host name is looked
  up when a connection is made (§7). A connection that carried a HEAD is not
  used again: an upstream that sends a body to a HEAD would have it taken for
  the next response. A request with another method than GET or HEAD, or with
  a body, has a connection of its own (§7).
- A request is sent only to an address that is up. §7 says when an address
  is up and when a request goes on to the next one. An empty list is
  refused, and so is one that names an address twice.
- `order` says at which address of the list a request begins. With
  `"list"`, the default, that is the first that is up. With `"turns"` the
  addresses that are up take turns (§7), and so share the requests. The
  requests of one client reach every address then, so an upstream whose
  servers keep a session in their own memory keeps `"list"`.
- `backup` is one address or a list of them, written as those of `address`.
  They are asked only after those, in their own order, whatever `order`
  says (§7). An empty list is refused, and so is one that names an address
  twice or one that `address` has too. A backup is an address like any other
  in everything else.
- The upstream gets the host of the request as `Host`. With
  `host = "address"` each address gets its own instead: its name as the
  file writes it there, or its IP address, with the port unless that is
  80. It is for addresses that are servers of others, each known by a name
  of its own. The default is `"request"`. The key (§5) has the host of the
  request in both cases, so an object is the same one whichever address
  gave it.
- `probe` is a path, with a query where it needs one. forebay sends a probe
  for it to each address of the upstream, the backups too, and no request
  to the upstream goes to one that fails it (§7). `probe_interval` is how
  often: every 10 seconds unless the upstream says otherwise, and at least
  every 2 seconds while the address fails it. It is written as `lifetime`
  of a route is, and zero is refused, as is the key without `probe`. More
  than a year counts as a year.
- `probe_host` is the `Host` of the probe, written as `host` of a route is.
  A `probe` needs it, as an upstream does not know the hosts of its routes.
  With `host = "address"` a probe gets that of the address, as a request
  does, and `probe_host` is refused, as it is without a `probe`.
- `lifetime` is how long a 200 of the route is fresh when it does not say so
  itself (§6): a whole number of seconds, minutes, hours or days, as in
  `"90s"`, `"15m"`, `"12h"` and `"365d"`. With `"0s"` such a response is
  stale at once. It is stored only if it has a validator or may be served
  stale, a variant only if it may be served stale (§6), and unless it is
  served stale a request for it has the upstream asked: whether it still
  stands, or for all of it again where it has no validator. Without
  `lifetime` it is not stored.
- `stale_while_revalidate` and `stale_if_error` are for how long a
  response of the route may be served stale, as by the directive of that
  name, when its `Cache-Control` has none (§6). They are written as
  `lifetime` is.
- `[quota.NAME]` is a quota (§2), which every route may name with `quota`. A
  route names one at most, and any number of routes the same one: what they
  store shares it. A route that names one that the file does not have is
  refused. Its name is written as that of an upstream.
- `size` of a quota is how much its objects may have before they compete for
  room with those of all others (§8). It is a floor and not a limit: as long as
  nothing else needs the room, they may have more. An object whose file, with
  all its forms, is larger than `max_object` does not count to the quota, so
  that a large one does not push many small ones out of it. Without `max_object`
  every object of the routes counts. Both are written as `size` of `[cache]`
  is, and zero is refused.
- The quotas together get at most 80% of `size` of `[cache]`. Where they are
  larger, each is scaled down by the same factor, and forebay logs that when it
  starts and when it reads the file again, with the sum and with what the sum
  may be. An eviction for `size` goes down to nine tenths (§8), so it always
  finds enough beside them. A quota that no route names does nothing, and is not
  in the sum.
- `head_timeout` is how long the head of a response has to arrive,
  counted from when the request began or its body last moved, and
  `body_timeout` is how long a body may stand still. Each is 60 seconds
  unless the route says otherwise. `late_after` is when a fetch is late
  (§7), and is 15 seconds unless the route says otherwise. The three are
  written as `lifetime` is, and zero is refused. More than a year counts
  as a year.
- A connection to the upstream has 5 seconds to open, and the lookup of a
  name is in them. That is fixed: it is of an address, and an address
  is the same one in every upstream that has it (§7). The 5 seconds count
  into the time of the head. So a `head_timeout` of 5 seconds or less is
  refused: it would always end before an address that takes no connection
  is found out, and the request would never go on to the next.
- forebay makes `dir` when it is not there, and writes a file
  `forebay_marker` into a directory that it made or found empty. It does
  not start on a directory that has anything in it and no such file: a
  start removes what it finds there and does not know (§8), and a wrong
  `dir` must not cost another program its files. It holds a lock on the
  file while it runs, so a second forebay does not start on the same
  directory.
- `size` bounds the sum of the sizes of the object files, and has no
  default. 1 GB is 1000000000 bytes, and `GiB` is accepted too. A response
  whose body is larger than a tenth of `size` is not stored (§6). While files
  are written, all of them may have about a fifth more (§8).
- `min_free` is how much of the file system that has `dir` forebay leaves
  free, whoever uses the rest (§8). It is written as `size` is and is 500 MB
  unless the file says otherwise, and `"0"` turns it off. What counts as
  free is what a process without privileges can still use (`f_bavail` of
  `statvfs`), and not the blocks that the file system keeps for root.
- Without `[purge]` nothing can be purged. The token is what the file
  holds, without a newline at its end.
- `listen` of `[metrics]` is the address where forebay tells its metrics
  (§10), also where systemd hands over the socket for the requests. Without
  `[metrics]` there are none and nothing listens for them. It is not that of
  `listen` above, and a file where the two are the same is refused, unless
  their port is 0, for which each gets a port of its own.

## 5. A request

1. A CONNECT gets a 501. A request gets a 400 when its target is neither
   a path nor a URI, and when it does not name its host: it has no
   `Host`, in HTTP/1.0 too, more than one, or one that is not a host
   with an optional port. Where the target is a URI, its host is the
   host of the request, and the upstream gets it as `Host`, unless each of
   its addresses gets its own (§4).
2. The route is found.
3. A `PURGE` is handled by §9.
4. The request is passed when its method is not GET or HEAD, when it has
   an `Authorization` header, when it has a body, when its `Connection`
   names a header of the request itself, when it is a GET with a
   `Range` and an `If-Match` or an `If-Unmodified-Since`, or when it asks
   for a WebSocket (all three below). A pass streams both bodies and stores
   nothing.
5. The key is the host in lower case, with its port if it has one, the
   path and the query, as they came. A HEAD has the key of the GET.
6. The index is asked for the object of the request (§2), and its times
   decide:

   | The object is | The client gets | A fetch |
   | --- | --- | --- |
   | fresh | the object | none |
   | stale, and may be served while it is revalidated | the object | one, in the background, unless one runs that the request can join (§7) |
   | stale otherwise, or absent | what the fetch gives (§7) | one that runs and that the request can join (§7), or a new one |

   A HEAD for an absent object is passed and starts no fetch. A request
   that no form of the object answers does not get the object (below). A
   request that finds the object absent is passed where forebay remembers
   that the response to one like it was not stored (§7).

An object is sent with its stored status and headers, but for `Vary` and
what the form changes (both below), with an `Age` that is computed and a
`Cache-Status` (§10). A stored 200 answers a client's `If-None-Match`, and
without one its `If-Modified-Since`, with a 304 when they match, also while
the object is still being written. A HEAD gets no body, whatever answers
it.

The identity form answers every request, also one with `identity;q=0`:
forebay answers no 406. A form with a coding answers a request that
accepts the coding and has no `Range`, as the bytes of a part are counted
in the identity form. A request gets the smallest of the forms of the
object that answer it, and the identity form where none is smaller than
that. While an object is written from a response it has the origin's form
alone, and everyone who follows the file gets that.

A request accepts a coding that its `Accept-Encoding` names with a weight
above zero, and any coding when the header has `*` with a weight above
zero and does not name that coding with zero. A weight that cannot be read
counts as zero, a coding that is named more than once is accepted only
where no member gives it zero, and `x-gzip` is gzip. A request without
`Accept-Encoding` accepts no coding. That departs from RFC 9110, which
lets a server choose any coding then, and it is what servers do.

An object has no identity form where the origin's form has a coding and
forebay has made none from it: until the job has done so, and for good
where the object has `no-transform` or its body gives none (§8). A request
that no form of the object answers is then passed where the object would
have answered it: a fresh one, a stale one that may be served while it is
revalidated, for which it starts that fetch as any request does, and one
that a fetch has stored or refreshed while the request waited. It is
passed as it came, but for what is said of a GET with a `Range` below, and
its response is not stored.

Where a fetch has failed or is late (§7), the object counts as absent for
such a request, which gets what a request gets that found no object. That
holds as well where a failure holds back the next fetch (§7), also when the
object may be served while it is revalidated: the request starts a fetch or
joins one where a request that found no object would. In every case it
queues the object for its identity form, unless it is to have none or its
body gave none (§8). So an object whose job has failed, as on a full disk,
does not cost the origin a request for each such client until the next 304
or the next start.

The stored headers are the origin's, and what a form changes is made when
it is sent:

- The origin's form has the origin's `Content-Encoding`, `ETag` and digests
  as they are.
- A form that forebay made has its own `Content-Encoding`, or none where
  it is the identity form, and the `Content-Length` of its bytes.
- A form that forebay made has the origin's `ETag` weak, as its bytes are
  others: `"abc"` becomes `W/"abc"`, and a weak one stays. Without an
  `ETag` there is none. A revalidation sends the upstream the origin's own
  (§6). `Last-Modified` is the same for every form.
- A form that forebay made is sent without the origin's `Content-MD5`,
  `Content-Digest`, `Repr-Digest` and `Digest`, which are of other bytes.

A response from an object names `Accept-Encoding` in its `Vary` where the
object is a 200 of a type that forebay compresses and has no
`no-transform` (§8), or where the origin's form has a coding. A 416 has no
headers of the object, and so no `Vary`. forebay adds the name unless the
origin's `Vary` has it, and writes one `Vary` line. It does so whatever
the size of the object and whichever forms are there, on a miss too, as
the next response for the URL may have another coding.

`If-None-Match` is compared weakly, and with the origin's `ETag`, so a 304
answers whichever form the client has. The 304 has the `ETag` of the form
that the request would have got. A HEAD that an object answers gets the
headers of the form that the GET would get. A request that no form answers
is passed with its conditions, and a HEAD is passed where the GET would
be.

A GET may ask for a part of the body with `Range`: one range of bytes,
given by its first and its last byte, by its first byte alone, or as a
number of bytes at the end. An object that is a 200 answers with a 206,
which has the headers of the object and a `Content-Range`, or with a 416
when no byte of the body is in the part. A 304 goes before both. In four
cases the client gets the whole of the identity form instead of a part, as
RFC 9110 allows:

- The `Range` is anything else, such as several ranges or another unit.
- The length of the body is not known: the object is still being written
  from a response that had no `Content-Length`.
- The body is empty.
- The request has an `If-Range` that does not hold. Neither a tag nor a
  date holds where forebay made the identity form. A tag holds if it is
  the `ETag` of that form, which must not be weak. A date holds if it is
  the `Last-Modified`, which must be at least a second before the `Date`,
  and only from a request that accepts no coding: its `Accept-Encoding`,
  if it has one, gives a weight above zero to nothing but `identity`. Such
  a client has asked for no form with a coding, from forebay or through
  it, but an origin that sends a coding to everyone has given it the bytes
  of that form, and so no date holds where the origin's form has one. Any
  other client may hold the bytes of one, and `Last-Modified` is the same
  for every form and for whatever the origin sent before.

The whole of the identity form of an object that is a 200 and a part of it
are sent with `Accept-Ranges: bytes`, to a HEAD too. No other response from
an object has an `Accept-Ranges`, and so none in a form with a coding: its
bytes are not the ones that a `Range` counts.

A part is read from the file of the object, where it waits for the bytes
that are not written yet. It is read there when it begins no more than
8 MB beyond what the file has. Otherwise the request is passed: a client
does not wait for a large body to arrive up to the part that it wants. So
what is there decides:

- An identity form in the store is whole, and a part of it is always read
  from the file.
- A file that a fetch writes has what is written so far.
- Where no fetch writes a file for the object, there is nothing. A part that
  begins within the first 8 MB starts a fetch or joins one, as any
  request does. One that begins later, or is counted from the end, is
  passed and starts no fetch.

A request for a stale object that waits for a fetch (step 6) waits for it
whatever part it asks for, as a 304 costs no body, and the rule holds for
what the fetch gives (§7).

A GET that was looked up and is passed with a `Range` asks the upstream
for `Accept-Encoding: identity`, as a fetch that it starts does (§6): the
client counts its bytes in the identity form. Where it accepts a coding
and its `If-Range` is anything but a strong tag, it is passed without its
`Range` and its `If-Range`, as it came otherwise, and gets the whole: a
date does not hold then (above), and one that forebay cannot read may
still be one for the origin. Any other pass sends a `Range` on as it came.

A GET with a `Range` and an `If-Match` or an `If-Unmodified-Since` is
passed. With them a client asks whether the part that it has is still a
part of the current response, and only the origin knows: the object may
be older than what the client has. RFC 9111 leaves both to the origin,
and forebay answers no 412 of its own.

In both directions forebay removes the headers of the connection:
`Connection` and what it names, `Keep-Alive`, `TE`, `Trailer`,
`Transfer-Encoding`, `Upgrade`, `Proxy-Connection`, `Proxy-Authenticate`
and `Proxy-Authorization`. A `Host` stays, whatever `Connection` names: the
one that step 1 says. Every other header of the front proxy goes to the
upstream as it came, `X-Forwarded-For` among them.

A request **asks for a WebSocket** when it is a GET over HTTP/1.1 without a
body, its `Connection` names `upgrade` and its `Upgrade` is `websocket` and
nothing else, both without regard to case. It is always passed, also where
an object is there for its URL, and it reaches the upstream with
`Connection: upgrade` and `Upgrade: websocket`. The 101 that answers it
reaches the client with these two as well (§7). Any other `Upgrade` is
removed as above, and the request is then what it would be without it.

A request whose `Connection` names a header that it has, other than
`Host` and those of the list above, loses that header on its way. The
upstream then answers another request than the one that the key stands
for, so such a request is passed.

A client's `Cache-Control` and `Pragma` change nothing: a reload does not
reach the origin.

The prototype leaves out two things that the RFCs require: it adds no
`Via`, and a request that is passed, such as a POST, leaves the object of
its URL as it is.

## 6. What is stored, and for how long

A fetch sends a GET with the headers of the request that started it, but
without the client's conditions and `Range`, and with an `Accept-Encoding`
that names those of Brotli and gzip that this request accepts (§5):
`br, gzip`, `br` or `gzip`, and `identity` where it accepts neither or has
a `Range`. So the request that started the fetch can take the response,
and the origin is asked for nothing that forebay cannot store. Most
responses of an application are not stored, and each of them goes to its
client in a coding that the client asked for, at the cost of one request
to the origin.

A revalidation adds `If-None-Match` and `If-Modified-Since` from the
object's validators, which are those of the origin's form. Its
`Accept-Encoding` follows the request that started it, by the same rule,
so it may ask for another coding than the origin's form has. An origin
whose tag matches whatever the coding answers with a 304 all the same. One
that has a tag for each coding and compares them strictly answers with a
200, which replaces the object together with the forms that forebay made.

A response is stored when all of this holds:

- Its status is 200, 301, 308, 404 or 410.
- Its `Cache-Control` has neither `no-store` nor `private`, and can be
  read: one that is not a list of directives, such as one with a stray
  quote, keeps the response out, as forebay does not guess what it
  forbids.
- It has no `Set-Cookie`.
- It has no `Content-Encoding`, or a single line of it that names one
  coding, in any case of letters, and the fetch asked for that coding:
  `br` or `gzip`. An origin that answers a fetch for `identity` with gzip
  sends that coding to everyone, and its response goes to the request that
  started the fetch as it came (§7).
- Its `Vary` names none of these: `*`; `Range`, `If-Range`, `If-Match`,
  `If-None-Match`, `If-Modified-Since` and `If-Unmodified-Since`, which a
  fetch takes away; and the headers of the connection that §5 lists.
- It says how long it is fresh, with `s-maxage`, `max-age` or `Expires`,
  or it says `no-cache`, or it is a 200 and its route has a `lifetime`
  (§4). A response that says none of these and gets none from its route is
  not stored: forebay does not guess a lifetime.
- It could be used again: its keep time, below, is after the time when
  its head arrived. That is, it is fresh for some time, or may be served
  stale for some time, or has a validator and is not more than 7 days
  past both. For a variant the validator does not count (below).
- Its body, as it comes, is not larger than a tenth of `size`, as far as
  its `Content-Length` says. A body without one is measured as it arrives
  (§7).

A response that is stored and whose `Vary` names a header other than
`Accept-Encoding` and `Host` is a variant (§2). `Accept-Encoding` is what
the forms answer (§5), and `Host` is in the key, so neither makes a variant
and neither is among its names. The names are all the others, from every
line of the `Vary`, in lower case, each once and sorted:
`Vary: Cookie, Origin` and `Vary: origin` with `Vary: COOKIE` give one list.

The value of a name is that of the request that started the fetch, as the
client sent it: the lines of the header in their order, joined with a comma
and a space, without the space around the whole. Nothing else is changed,
and case counts. A header that the request does not have is a value too, and
another than an empty one. A variant answers a request that has its key and,
for each of its names, its value.

No header has a rule of its own. `Cookie` and `User-Agent` are names like
any other, compared by their whole value, and no setting changes that. So a
`Vary` on a header that differs for every reader gives each reader a
variant: the cache keeps those of a key that were used last, up to the bound
of §8, and answers little.

A variant is stored only if it can be served without asking the origin: its
fresh time or one of its two times to serve stale, below, is after the time
when its head arrived. A validator alone does not keep it, as it keeps an
object without names for 7 days. An application answers each reader who is
signed in with `Vary: Cookie` and `no-cache`. Each such response would be a
file that is written and that nobody else reads, and at best the one reader
would have it revalidated, whose browser has it already. A variant that is
stored has the keep time of any object.

A stored object has a time when it was **born**: when its head arrived,
less the age it already had by RFC 9111 §4.2.3. Its `Age` is the time
since then. It has four more times:

| Time | Until then | From |
| --- | --- | --- |
| fresh | it is served as it is | born + `s-maxage`, else `max-age`, else `Expires` − `Date`, else the `lifetime` of the route; born itself with `no-cache` |
| while-revalidate | it is served stale, and revalidated in the background | fresh + `stale-while-revalidate`, else the `stale_while_revalidate` of the route |
| if-error | it is served stale when a fetch fails or is late (§7) | fresh + `stale-if-error`, else the `stale_if_error` of the route |
| keep | its file stays, so that it can be revalidated | the later of the two before, plus 7 days if it has a validator |

A lifetime below zero counts as zero. The two middle times do not depend
on each other, and neither is before the fresh time.

`must-revalidate`, `proxy-revalidate`, `s-maxage` and `no-cache` forbid a
stale response, so with any of them the two middle times are the fresh
time. Without `stale-while-revalidate` or `stale-if-error`, from the
response or else from its route, there is no such span either: forebay
serves stale only where the origin or the route said so.

The `lifetime` of a route fills in and sets nothing aside. A 200 that says
nothing of how long it is fresh counts as one with a `max-age` of that
length, and every other line of the list above holds for it. A response
that does say is believed, whatever the route has. A 301, 308, 404 or 410
gets nothing from the route: a server that lags behind the others answers
404 for what they have, and that must not stand for as long as the file
would. The object has the headers of the response and no `Cache-Control`
that the origin did not send: what a route says is for forebay, not for
the client.

The `stale_while_revalidate` and the `stale_if_error` of a route fill in
likewise, each for itself. A response that is stored and whose
`Cache-Control` has no `stale-while-revalidate` counts as one with that
directive and the length that the route gives, and so for
`stale-if-error`. That holds for every status that is stored, but not
where one of the four directives is there that forbid a stale response. A
response that has the directive is believed, also when its length is zero.
A time from the route counts in the list above as one from the response
does. So a response that is stale as it arrives and has no validator,
which could not be used again otherwise, is stored for as long as its
route lets it be served stale.

So a route with one of these settings is for responses that are the same for
everyone who asks, or whose `Vary` names what they depend on. A request with
a `Cookie` is looked up like any other, and the key has no cookie: a page
that an origin makes for one reader, and whose `Vary` does not name
`Cookie`, would be stored, unless a line of the list above keeps it out, and
the next reader could get it.

## 7. The fetch

A fetch is for the object of the request that started it (§2), as the lookup
of that request gave it: the object without names where the key had no
names, or the variant by the names that the key had and for the values of
the request. It stays the fetch for that object, whatever becomes of the key
meanwhile, until the head of a response that is stored (below). A request
that needs a fetch joins one that runs for its own object, by the same names
and the same values, and starts one only where there is none that it can
join. So the readers of one variant do not wait for the fetch of another.
The request then waits for what the fetch gives, unless it is passed for
what forebay remembers (below). A fetch outlives the request that started
it: a client that goes away stops nothing.

So all who wait for the head of a response asked for the same object, and an
object that a fetch gives without storing a response is for each of them:
the one that the store has when a 304 has come, or when the fetch has failed
or is late (below). Only a response that is stored may be for some of them and
not for the others.

When the head of the response has arrived, the fetch is one of these:

- **Stored.** The response may be stored. Its head is written to a temporary
  file and the body follows as it arrives, as the origin's form. Everyone
  who waits and whom that form answers (§5) reads the file as it grows (§8),
  and everyone else who waits is passed. Where the response is a variant,
  that holds for those who have its values, and the others look the key up
  again (below). At the end the file becomes the object, in place of the one
  before, and of all that the key has by another list of names (§8).
- **Refreshed.** A 304 answered a revalidation, and is about the object
  (below). Its headers are laid over the object's own, except those that
  describe the stored body, such as `Content-Length`, `Content-Encoding`
  and the four headers with a digest (§5): a revalidation may ask for
  another coding than the origin's form has, and a digest of the 304 is
  then of other bytes. The result is judged by §6 as a response is, with
  the settings of its route, but the coding of the object may be another
  than the fetch asked for. If it may be stored, the object gets it and new
  times (§8), and everyone who waits and whom a form of it answers (§5)
  reads its file, which is whole. Everyone else who waits is passed. The
  object keeps the forms that it may still have by its new headers: the
  origin's form always, the identity form that forebay made unless they
  have `no-transform`, and the Brotli form that forebay made where forebay
  compresses the object (§8). If it may not be stored, the object is
  removed and everyone who waits asks the upstream itself, as a pass.
- **Not stored.** The response may not be stored. It goes, as it comes but
  for what the conditions and the `Range` of the request change (below), to
  the request that started the fetch, if that one still waits. Every other
  request that waits asks the upstream itself, as a pass. The object that
  was there is removed: the origin gave another answer. That is the one that
  the fetch was started for, the one variant or the object without names,
  and every other variant of the key stays, whatever the `Vary` of the
  response: that the response to one reader may not be stored, as one with
  `Set-Cookie`, says nothing about what the others were sent. What the
  fetch was for is remembered (below).

  A response that may be stored and that there is no room for (§8) goes the
  same way, and the object that was there is removed for the same reason.
  Only that is not remembered: the room says nothing about the URL.
- **Failed.** No response came: the connection did not open, broke or
  timed out. A 500, 502, 503 or 504 is a failure too. The object that was
  there stays in every case. Who waits gets the object if its if-error time
  has not passed and a form of it answers the request (§5). Otherwise a 5xx
  goes to the request that started the fetch and the others ask the
  upstream themselves, and with no response at all everyone gets a 502, or
  a 504 after a timeout.

The names of a variant are known only from the response, so a response may be
stored by another list of names than the one that its fetch was started by. A
304 is no such response: a fetch that it answers stays the one for the object
that it was started for, and brings no list. But from the head of a response
that is stored, the fetch is for the object that it writes: the variant by
the names of the response and for the values of the request that started the
fetch, or the object without names. Those who wait and have other values for
those names look the key up again (§5), find the names, and join or start the
fetch of their own variant. A request does so at most three times, and is
passed when it would do so once more: it would wait forever on an origin
whose `Vary` changes with every response.

From that head until the fetch is over, a request that needs a fetch, be it
one in the background, goes by the list of the response, which may be none,
and not by that of what the store has. Where several such fetches run, the
one whose head came last counts. An object that the store has for the key by
another list, or without names where the response has names, counts as
absent for a request that has to wait for a fetch by this list. It does so
for a fetch that is started by this list too, which sends no validators of
it and gives it to nobody when it fails or is late. An object that may be
served without waiting for a fetch is served as before: a fresh one, one
that may be served while it is revalidated, and one within the 10 seconds
after a failure (below).

Two fetches may then write the same object, as when one that was started for
the object without names and one that was started for a variant get
responses by the same names and for the same values. Each writes a file of
its own, and the one that gets its name later stands (§8). A request joins
either.

A 304 is about the object that the revalidation asked about, unless it has
an `ETag` that is not the object's own, or its headers, laid over the
object's own, give another list of names than the object has (§6). Such a
304, and so one with an `ETag` for an object that has none, is about another
object: the object is removed, and everyone who waits asks the upstream
itself, as a pass. A 304 has no body that could be stored under the other
list. One without a `Vary` leaves the stored one, and so the list. Two tags
are the same where they differ in nothing but the `W/` of a weak one, and
the object keeps its own `ETag`: that of the 304 is not laid over it. That a
strong and a weak tag count as the same departs from RFC 9111. nginx sends
the tag of a response that it compressed weak, and that of the 304 strong.
forebay asked with one tag, and the 304 answers it.

A 304 says something of the body that the revalidation asked about, and of
no other. The store may have another by then, as when a fetch hung while the
object was displaced and stored anew. Then nothing is refreshed, and nothing
is removed by a 304 that may not be stored. The same holds where the object
is gone. Who waits gets what the store has for it, where that is fresh or
may be served while it is revalidated (§5), and is passed otherwise. A body
that is there is never replaced by an older one.

A response that is not stored answers the conditions of the request that
started the fetch as an object does, by the same rule (§5): where it is a
200 and they match, the client gets a 304, whatever its `Range`. The body is
dropped and not read, which closes the connection to the upstream unless it
has arrived already. The 304 has those headers of the response that the 304
of an object has, as they came, and every `Set-Cookie` of it: an origin
sends that with its own 304 too, and a client that lost it could lose its
session. `Cache-Status` and the log say of the upstream what they say with
the 200. Whoever else waited is passed with its conditions, and the origin
answers them.

Without conditions that match, such a response answers the `Range` of
the same request as an object does, by the same rules on `If-Range` (§5),
where it is a 200 with a `Content-Length` and no `Content-Encoding`: with
a 206, with a 416 or whole. For a 206 forebay drops the bytes before the
part as they arrive and reads none after it, which closes the connection
to the upstream unless the rest has arrived already. It drops no more than
8 MB: for a part that begins later, the response is dropped and the
request is passed. A response with a `Content-Encoding` goes whole and as
it came, as the client counts its bytes in the identity form.

When a fetch ends as not stored, forebay **remembers** what it was for: the
key and, for the names in the `Vary` of the response as §6 has them, the
values of the request that started the fetch. Where the `Vary` gives no such
names, or keeps the response out by itself, they are the names that the
object of the fetch had. These may be none, and then it is the key alone. For
60 seconds a request that has the key and those values, and that finds no
object for itself, is passed at once. So where an application answers every
user of one URL with a response of their own, nobody waits for the head of
another's response and then for that of their own.

- A request that finds an object for itself gets what it gets without this,
  also where the object is stale and may not be served before the origin was
  asked: the request starts a fetch or joins one, and has the object where that
  fails or is late. An object that counts as absent for it (§5) is none.
- A request that finds none joins a fetch that has the head of a response for
  it, as it reads the file and need not wait.
- When the 60 seconds are over, the next such request starts a fetch, unless
  one runs that it would join. That one it does not wait for, and is passed.
  What is remembered stays until the head of the fetch that it started has
  come, and the requests that come before that are passed.
- Where the response of a fetch may be stored, or a 304 refreshes the object,
  all that is remembered of the values of the request that started it is
  forgotten, and those who come find the object. Where the response is not
  stored, that is forgotten too, and what is remembered in its place, by the
  `Vary` of the new response, holds for 60 seconds anew.
- A fetch that fails, and a 304 after which the object is removed, do not say
  whether a response would be stored. What is remembered stays as it was, and
  neither has anything remembered that was not.
- When a request that is passed for this gets a 200 that a fetch could have
  stored, what it was passed for is forgotten, and the next request starts a
  fetch. That is for an origin that names no `Vary` on what may not be
  stored: the page of a reader who is signed in would otherwise keep that of
  the readers without a cookie from being stored. Such an origin still pays for
  it: the very next request for the key has to be one whose response can be
  stored, as any other has the key alone remembered again, so the fewer such
  readers there are, the longer the page stays unstored. A reader who sends a
  validator and gets a 304 forgets nothing. An origin that names the `Vary` on
  both kinds of response has none of this.
- A response is not remembered whose head may be stored and of which nothing
  is in the store all the same: its body grew too large (below), there was no
  room for it, or the store did not take it.

It goes by the values and not by the key alone for a page with `Vary: Cookie`
that is stored for the reader without a cookie and not for one who is signed
in. By the key alone the response to the one who is signed in would have all
readers passed once the stored variant is gone, and those without a cookie
would never bring it back. So only the next requests of that one reader are
passed.

A key may have several lists of names here, one for each `Vary` that its
responses had. A request is compared by each of them, and where it has the
values of more than one, the time counts from the last.

This is in memory, and a restart begins with none. A purge of the key forgets
all that is remembered of it (§9), and a configuration that is read again
(§10) changes nothing of it. forebay remembers 10000 of these at most, and
the oldest goes first. A key has at most 8 lists of names, and the one whose
last response is the oldest goes with all that is remembered by it. forebay
keeps a number for the key and one for the values, not the text, so large
headers take no memory here. There is no setting for the time or for how many
there are.

A fetch that fails after the body began removes its temporary file, and
the clients that read it lose their connection: the response that they
were promised cannot be completed. It is a failure like the others, and
the object that was there stays. A write that fails, as on a full disk, ends a
fetch in the same way, and then nothing is stored for a while (§8), so that the
next requests get their responses.

A body without a `Content-Length` that grows larger than a tenth of `size`
is still written to its end, for those who read it. Then its file is removed
and nothing is stored, and the object that the fetch was started for is
removed, as for a response that may not be stored.

After a fetch has failed, no new one starts for 10 seconds for the object
that it was started for, if that may still be served by its if-error time:
requests get the object at once. Without this every request would wait for
an origin that is down before it got the stale object. A request that no
form of it answers starts a fetch or joins one all the same, as the object
counts as absent for it (§5).

A fetch for an object that is there is **late** when the head of a response
has not arrived by the `late_after` of its route, counted from when the
fetch started: 15 seconds unless the route says otherwise (§4). Everyone who
waits then gets the object if its if-error time has not passed, and so does
every request that joins the fetch after that and before the head has
arrived. Those that no form of it answers wait for the fetch,
as without an object (§5). A request that joins once the head is there gets
what the list above says of that response. The fetch goes on behind the
others, and what it gives in the end counts as above: it may store, refresh
or remove the object, and when it fails, the 10 seconds begin. So an origin
that takes a request and does not answer costs a client that time, and not
the time that the head has. A route whose clients give up sooner than that
has a shorter one. An object whose if-error time has passed is not served
so, and its requests wait for the fetch. Neither is a fetch late that a
purge has cut off (§9): the object is gone for those who wait.

Where a fetch gives those who wait the object that is there, refreshed or as
it failed or is late, they get it as the store has it at that moment, and not
as it was when the fetch began: with a form that a job (§8) has added since,
and with a newer body if it has one. One that was stored or refreshed after
the fetch had failed or was late is served by its own if-error time, at the
moment when a request gets it. Where the store has none any more, as after an
eviction, it counts as absent.

A fetch whose connection breaks before the head of a response has arrived
is sent once more to the same address, on a new connection. The upstream
may have closed a connection that forebay kept just as the request was
written to it, and forebay cannot tell that from an upstream that broke
off over the request. A fetch is a GET without a body, so asking twice
does no harm. A pass that is a GET or a HEAD without a body is sent once
more in the same way.

Any other pass is not sent again, as the upstream may have acted on it. It
goes on a new connection each time, which is not used again, and so never
meets one that the upstream closed for standing idle. When its own
connection breaks, the client gets a 502.

A fetch goes on to the next address of its upstream that is up in two
cases: the connection to an address did not open, or the address answered
with a 502, 503 or 504, which says that this server cannot answer now and
nothing about the others. Each address is asked once at most, in the order
of the list, and after the list the backups of the upstream in theirs (§4).
So a backup is asked when no address of the list is up, or when every one
that was asked sent the fetch on. What the fetch gives is the last response
that came, and it is without a response only when no address gave one.
Nothing else moves a fetch on: not a head that does not come in its time,
not a connection that broke twice, and not a 500. A pass that is a GET or a
HEAD without a body goes on in the same way.

Any other pass goes on only when the connection to an address did not open,
in the same order and with its body, if it has one: nothing of it was
written then. forebay takes nothing of the body from the client before a
connection is open, and a client that waits for a `100 Continue` gets none
before. After a response, whatever its status, and after a connection that
broke, such a pass goes nowhere else: the server may have acted on it.

A request that asks for a WebSocket (§5) goes to the upstream as any GET
that is passed, by the rules above and with the `head_timeout` of its route,
but on a connection of its own, which is not used again. A 101 with
`Upgrade: websocket` is the upstream's word that it speaks WebSocket from
there on. The client gets it with the headers of the upstream, and then
forebay copies the bytes of each side to the other and reads none of them:
what a side sent right behind its request or its 101 is the first of them.
Every other response is that of a pass. A 101 to another protocol, or one to
a request that did not ask for a WebSocket, is a 502.

When one side has ended what it sends, forebay hands on what is left of that
and ends its own sending to the other, which so sees the end behind the last
byte. A side may read on after its end, so forebay goes on handing it what
the other still sends, until that ends too, for 10 seconds at most from when
it handed the end on, and then closes both. An end is behind the bytes that
were sent before it: where the other side takes nothing, forebay does not
see it. When a side fails, forebay closes both at once, whatever the other
does, also where it takes nothing.

There is no bound on how many such connections there are, and none on how
long one stands still while neither side has ended: `body_timeout` does not
hold for it.

A side may be gone without a word, and forebay sets TCP keepalive on both
sockets to find that out. After 60 seconds without a byte from it the system
asks the side whether it is there, every 15 seconds, and the connection has
failed when 4 of these got no answer: 2 minutes after the last sign of life.
The system does not ask while bytes are on their way to that side. It sends
those again until it gives up, which takes Linux about a quarter of an hour.

With `order = "turns"` (§4) a request to the upstream begins at the address
after the one where the last request to it began, of those of the list that
are up, and goes on from there around the list. The first one begins at the
first address. The turns count the requests to the upstream and not those of
clients: a fetch that many requests wait for takes one turn, a request that
is sent once more to the same address or goes on to another takes no further
one, and a request that finds no address of the list up takes none. They are
of the upstream: all routes that name it take them together, and another
upstream with the same addresses has its own. They begin anew when the
configuration is read again (§10).

The name of an address is looked up for each new connection, by the
system's resolver. forebay keeps what the last lookup gave that did not
fail. When a lookup fails or has not ended after 2 seconds, forebay connects
to those addresses, so that a resolver that is out takes no origin away. The
lookup goes on, and what it gives is kept for the next connection. Whoever
needs the same address meanwhile waits for that lookup and starts none, and
once it is late uses the last addresses at once. What is kept is of the
address, as long as a route has it, and is lost with a restart.

A name that has no earlier addresses has the whole 5 seconds of the
connection for its lookup. When that fails or does not end in them, the name
is left alone for 2 seconds: a connection in that time fails at once, and
the request goes on to the next address. A lookup that is still running
after the 2 seconds is waited for again, and no second one is started.

An address is **down** from the moment a connection to it does not open,
for whatever request, and no request is sent to it while it is. What
counts is what the address did: it refused the connection, it could not
be reached, or it left the connection unanswered until the 5 seconds were
over. That holds for the last addresses of a name too. They are what
forebay knows of the address, and its own tries (below) look the name up
again: they find the address where it is now once the resolver tells. A
connection that forebay could not make for a reason of its own, such as
no file descriptor left or a name that it could not look up, says nothing
about the address: the request goes on as after any connection that did
not open, and the address stays up. An address that left a connection
unanswered after a first lookup of more than 2 seconds stays up too, as it
had too little time.

forebay tries by itself to open a connection to an address that is down,
2 seconds after the last one failed, and the first one that opens puts
the address back. An address is the same one in every upstream that has
it, as a backup or not: when a request to one upstream finds it down, it is
down for all. An address that opens connections and answers with errors is
not down. Each request that may go on finds that out for itself, unless the
upstream has a probe.

A probe is a GET for the `probe` of an upstream (§4), on a connection of its
own, which is closed after the head of the response. Its headers are the
`Host`, `User-Agent: forebay`, by which the log of the server tells it from
the requests of clients, and `Connection: close`. It is good when the head
of a response with a status from 200 to 399 comes within 5 seconds, counted
from when forebay begins to connect, which begins with the lookup of a name.
A redirect is not followed. Any other probe that was sent is not good. One
that forebay could not send for a reason of its own, which a name that was
not looked up in the 5 seconds is too, says nothing about the address, as
for one that is down. It counts neither way.

An address **fails** a probe when two in a row were not good, not counting
those that could not be sent, and is back with the first good one. That
number and the 5 seconds are fixed. Until its probes say so it does not
fail: not after a start, and not when the address or the probe is new after
the configuration was read again (§10).

The first probe goes out at once. The next one begins `probe_interval`
after the last one began, or when that one is over where it took longer.
While the address fails the probe, or needs a good one after it was down
(below), the next one begins after 2 seconds where the interval is longer:
a server that is well again does not wait for a long interval. Upstreams
that have the same address, `Host` and path share one probe and what it
finds, and the shortest of their intervals holds. forebay does not spread
the probes in time: after a start all begin together.

An address is **up** for an upstream when it is not down and does not fail
the probe of the upstream. The requests to another upstream that has the
same address without a `probe`, or with another, still go to it. When no
address of an upstream is up, its backups among them, a request is answered
at once, as one whose connection did not open: a fetch has failed, and a
pass gets a 502.

A probe whose connection does not open takes the address down for every
upstream, as a request does. An address that is down gets no probe, as the
tries above are what puts it back. When a connection has opened, a probe
goes out at once, and the address is up for an upstream with that probe
once one was good. If the first one is not good, the address fails the
probe without a second.

Apart from a fetch that is late, the upstream's timeouts are the only
limit on how long a request waits for a fetch. The 5 seconds to open, with
the lookup, and the time of the head count anew for each address that is
asked, and for a request that is sent once more.

## 8. The store

```
<dir>/forebay_marker              what marks the directory, and its lock
<dir>/objects/<2 hex>/<32 hex>    an object
<dir>/tmp/<random>                a file that is being written
```

The name of an object is 128 bits of the SHA-256 of its key and, for a
variant, of its names and values too, written so that no two objects give
the same bytes. For an object without names they are those of the key alone.
The directory is the first byte of the name.

An object is one file: a header of 56 bytes, the meta, and the bodies of
its forms in the order of their places in the header. The numbers of the
header are little-endian:

| At | Bytes | What |
| --- | --- | --- |
| 0 | 8 | a magic number |
| 8 | 4 | the version of the format, 2 |
| 12 | 4 | the length of the meta |
| 16 | 1 | the number of forms, 1 to 4 |
| 17 | 36 | four places for a form, each 9 bytes: its coding in 1 byte, its length in 8 |
| 53 | 3 | not used, zero |

A coding is written as a number: 0 for the identity form, which has none, 1
for gzip and 2 for Brotli. Each is there at most once, and a place beyond
the number of forms is zero. The first place is the origin's form, and
its length is written when its body has ended. Where a form begins
follows from the lengths before it, and the header, the meta and the
forms together are as long as the file.

The meta has the key, the place for a variant, when the object was born,
its four times, the status and the headers. The headers are the origin's,
whatever forms the file has. The place for a variant has its names and
values (§6): their number, and for each its name, whether the request had
the header, and its value. The number is zero for an object without names.

forebay writes the origin's form first, then the identity form if the first
is not it, then a Brotli form if the first is not it. It makes every form
after the first itself (below), and a Brotli form only from an identity
form. So a file has one of these:

- identity; identity and Brotli
- gzip; gzip and identity; gzip, identity and Brotli
- Brotli; Brotli and identity

The format has room for more, and a file that uses it was written by rules
that this forebay does not have, so a start removes it (below). The
encoding is forebay's own and may change: a file of another version is not
read, and is removed at start.

**The bytes of a file never change once it has its name.** It is written
under `tmp/`, synced, and renamed into place, and that is the only way an
object comes to be: from a response, from a job that adds a form, and from
a 304 that needs a copy (both below), which copy the forms that are there
with `copy_file_range`. Removing an object unlinks its file. A client that
reads a file keeps reading it after it is replaced or removed. So nothing
locks a file, and no file is half an object. A file is made with the mode
0600, as an object file holds what a request sent, the values of a variant,
and only forebay reads it.

A file under `tmp/` has a writer and any number of readers. The writer
says how many bytes it has written and when it has finished. A reader
reads up to there and waits for more. It reads one form, may begin anywhere
in it, and may end before it does.

The sync costs the client nothing, as it comes after the last byte has
been written and the clients follow the file. Without it a power failure
could leave a file of the right length and the wrong content.

**A 304 sets an extended attribute** on the file of the object,
`user.forebay.head`, and copies no body. The value is one byte with its
version, 1, and then when the object was born, its four times and its
headers, encoded as in the meta. Whoever opens the file, a start too, takes
these from the attribute where there is one, and the rest from the meta. An
attribute that cannot be read or decoded, or has another version, is
ignored: the older times and headers of the meta count then, also where they
let the object be served for longer than the last 304 did.

A power failure may take an attribute that is not synced away, and what the
object had before is back. So the file is synced where one of the four times
ends before the one that the object had, as when `must-revalidate` takes the
place of a `stale-while-revalidate`, before anyone who waits learns of the
304. The body is not written for that. Any other attribute is not synced.
What comes back is then served for no longer than what was lost, and forebay
asks the origin sooner. A 304 that comes while such a sync runs is synced
too, whatever its object. When a sync fails, nobody can say what the disk
has: that is logged, the object is removed, and those who wait are passed.

The attribute is set under the lock on the names, on the file that has the
name then, and only while the object has the body that the revalidation asked
about (§7). A form that was added meanwhile stays so. The index gets the new
times in the same step, and forgets a failure that it had noted. A file that
is written later has the head of that moment in its meta, and no attribute.

The object is copied in two cases, with the new head in the meta of the new
file:

- The attribute cannot be set, whatever the reason: the file system has none,
  or the value is too large for it. ext4 takes about 4000 bytes for all
  attributes of a file, XFS 64 KiB for one.
- The object loses a form by its new headers (§7).

Those who wait for the fetch do not wait for the copy. They read the old file,
which is whole, with the new head and the forms that stay. The copy takes the
name by the rule for the job (below): only if the object did not change
meanwhile, in up to three tries. If it cannot be written, that is logged, and
the object stays as it was, also where there is no room for it (below). The
name of the new file is not synced. So a power failure just after may bring the
old file back with its times, as it may when a new response takes the place of
an object or one is removed (§9).

What a fetch stored last decides whether a key has an object without names
or variants, and by which list (§2). When the object that a fetch wrote gets
its name, everything that the key has by
another list, or by none where the object has names, is removed. So a
variant takes the place of an object without names, an object without names
that of all variants, and a variant by one list that of all variants by
another. A 304 and a response that is not stored do none of this (§7).

A key has at most 32 variants. When one more gets its name, the one of the
others that was used longest ago is removed. That bounds what one URL may
hold of the cache, and there is no setting for it.

The index holds, for each object in memory, its name, its size, when it was
born, its four times, its quota, when it was last used and when a
fetch for it last failed and why. The size is that of the file, with all its
forms, and the index knows nothing else of them. For each key that has variants it
holds their list of names and which objects they are. So a lookup reads no
file: it asks for the key, learns the names, takes their values from the
request and asks for the variant. A hit reads the header, the meta and a
form from the file. Whoever reads the file of an object, a fetch that
revalidates it too, compares the key, the names and the values in the meta
with its own: on a difference the file counts as damaged.

An object whose file is damaged is removed when that is found, unless it has
got another file since, and the next request fetches it. forebay logs each time
that an object could not be read. That is found in two places:

- Where the file is opened. Its length is not what its header says, its header
  or its meta is not one that forebay writes, or the system reports an error of
  the disk or of the file system (`EIO`, `EUCLEAN`, `EBADMSG`). The object is
  absent for that request already, also for one that starts no fetch. Any other
  error is not about the file, such as that of too many open files or of a
  missing permission: the object stays, and counts as absent for the request.
  The fetch that this starts opens the file again.
- Where a part of a body is read, by a client, by a 304 that copies the object
  or by the job (below). The object is removed behind the reader, whatever the
  error, unless the system lacked the memory. A client has the head by then and
  loses its connection, as the response cannot be completed.

At start forebay finds the file `forebay_marker` or writes it, and takes the
lock on it (§4), before it changes anything else. A directory that it may
not use, or that another forebay holds, is left as it was. Then it empties
`tmp/`, reads the header and the meta of every file under `objects/` and
fills the index. It removes a file that is not an object, one of another
version, one whose length is not what its header says, one whose name is not
that of its key, names and values, and one past its keep time. It removes
one that has anything but what forebay writes, too: a number of forms
outside 1 to 4, a coding that it does not know, forms that are not one of
the sequences above, a first form of another coding than the stored
`Content-Encoding` says (without that header it is the identity form), a
place beyond the number of forms or one of the three bytes that are not used
that is not zero, or names that are not a list as §6 has it: in lower case,
each once, sorted, and without those that make no variant or keep a response
out. A file that the system does not let it read stays, and is logged.

The files of a key that are left may not agree on one list of names, as
after a power failure between the name of a new file and the removal of the
others. The start then keeps those with the list of the one that was born
last, or with either list where two of them were born at the same time, and
removes the rest. Of more than 32 variants of a key it removes those that
were born first. It listens when that is done.

When the files together pass `size`, forebay removes objects until they are
at nine tenths of it. The next to go is always the first of these:

1. One past its keep time, whatever quota it counts to.
2. One whose key no route takes.
3. The one used longest ago of the remainder and of all quotas that are
   **passed**, taken together. A quota is passed when the objects that count to
   it are together larger than it.
4. The one used longest ago of the quota that is fullest in proportion to its
   size.

An object counts to the quota of its route (§4) where its file is no larger
than the `max_object` of that, and is in the remainder otherwise. So a group of
routes within its quota loses nothing while others store much. Beyond it the
last use decides, as it does for all others: after a new version of a site its
old files go, and the files that are asked for stay. What counts to a quota is
looked at again for each object that goes, and a group is left alone as soon as
it is no longer over its quota. It may end below that by the one object that
crossed the line. The fourth case is only for a disk that is short (below), as
the quotas have at most 80% of `size` (§4).

A variant goes as any object does, and the others of its key stay. A hit writes
the time of use without a lock, unless it gives the object another quota, and
so does a request that is passed as no form of the object answers it (§5). A
new object counts as last used when its body ended, one that a 304 refreshed
when it got its new times, and after a restart an
object counts as last used when it was born.

The quota of an object is that of the route that the last request for it took.
It is in the index and not in the file: at a start an object gets that of the
route that takes its key. After a configuration that was read again (§10) the
new sizes and the new `max_object` hold at once, and nothing is removed for
that by itself. An object that no request asks for stays with its quota, by the
name of that, until the next start. It is in the remainder where no route names
a quota of that name any more. That no route takes its key only a start finds
out.

**No response is promised from a file that has no place.** Before a file is
made under `tmp/`, and so before a client gets the head of a response from it,
`room` looks whether there is room. Where there is none, nothing is stored:
the response goes to its clients as one that may not be stored (§7), and no
connection breaks. There is room when all of this holds:

- No write has failed in the last 10 seconds (below).
- The object files, together with what the files under `tmp/` have or have
  reserved, are no more than a tenth above `size`. The new file is not
  counted. As a body with a length is at most a tenth of `size` (§6), all files
  together stay below about 1.2 times `size`, but for bodies without a length,
  which count as they grow, and the copy of an object with several forms, which
  may be longer than that. Without this bound many responses at once outrun
  the eviction, which begins only when one has ended.
- The file with its whole length fits on the disk and leaves `min_free` (§4)
  free. forebay asks what is free, evicts where that is too little (below), and
  then reserves the length with `fallocate`, so that no other program can take
  the room while the body arrives. When the file is complete, or is given up,
  it gives back what it did not use. A file system without `fallocate` has the
  look alone: glibc's way around it, which writes the whole file with zeros, is
  not used. Where the system does not say what is free, that is logged at the
  start, and the reservation alone decides.

Where `min_free` is not below the size of the whole file system, nothing can be
stored and a start removes all objects, as the floor asks for. The start logs
that, with both numbers.

A body without a `Content-Length` has nothing to reserve. It needs `min_free`
and room for its head at the start, and may use up the room of `min_free` while
it is written. **Not done**: a bound for such a body. A very long one is
written to its end (§7), so it can use up the floor and then fill the disk.

**When a write fails all the same**, or a sync, that of an attribute too, a
rename or a new file as the disk is full or a disk quota is used up, forebay
stores nothing for 10 seconds. The clients that read the file lose their
connection, as the response cannot be completed. The requests after them are
passed and get theirs, where each would otherwise break in the same way.

A disk may be full whatever is free on it, as when the file system can have no
more files, when a disk quota is used up, or when a body without a length needs
more than there is. So after `ENOSPC` or `EDQUOT` the first file that is to be
written after the 10 seconds has forebay remove objects first, in the order
above: a tenth of them, by their number and by their sizes, and at least as
much as the file had that failed with the part that was refused. That is done
once for a failure. Where nothing was stored since the last time, that was no
help, and it is a hundredth in place of a tenth. Nothing is removed for a body
that is longer than one that is stored: it would not be stored with that room
either.

**Eviction for `min_free`** removes objects in the order above until enough is
free. forebay does so when a new file needs the room, and looks at the floor
after each object that is stored and at the start. If something else fills the
disk, the cache shrinks to what fits, down to nothing, and goes on with what is
left. Nothing polls the disk, and a hit does not ask. Free space is not only
forebay's, and what a removal brings may come late or never, so an eviction is
bounded:

- It removes no more than what is missing, by the sizes of the files, and a
  hundredth of the cache. That is so that not every response has the whole
  index read. It ends sooner when the disk shows that there is enough.
- A file that was removed and that a client of forebay still reads is counted
  as free that comes back, for 10 seconds from its removal: nothing more is
  removed for that room, and until it is there the new response is not stored.
  After that the room counts as used by someone else. So a client that stands
  still costs the cache as much as the files have that it holds, once, and not
  more however long it stays. Where the next to go is such a file too, its 10
  seconds follow: responses that need the room may not be stored for that long
  for each of them.
- When an eviction brought no more than a quarter of what it removed, as the
  file system frees later or others write as fast, there is no other one for
  free space in the next 10 seconds. The files that would need one are not
  stored meanwhile.
- Where even an empty cache would leave too little for a file, nothing is
  removed for it, but only for the floor.

An empty cache has nothing to remove, and each response then costs a few calls
of `statvfs`. The look, the eviction and the reservation are one step, so that
no two responses take the same room, and a client may wait for them before it
gets its head. Hits do not wait: of the threads of tokio in which files are
opened and read, those that make a file take no more than 64 at once. Where the
reservation is refused though the disk has the room, as for a disk quota,
forebay evicts as much as the file needs and tries once more.

The files that forebay writes on its own keep to the same rules: a form that a
job makes, and the copy of an object that gets one or that a 304 has copied.
The object that is copied is not evicted for its own copy. Without room there is
no copy, and the object stays as it is.

forebay gives an object an identity form when the origin's form has a
coding and the `Cache-Control` has no `no-transform`, whatever the status,
the type and the size of the object: without it every request that does
not accept the coding costs the origin a request. The form is made only up
to 100 MB, and no longer than the largest body that forebay stores (§6): a
small cache is not emptied for one decoded body.

A body that is longer than that when it is decoded gives no identity form,
nor does one that cannot be decoded to its end: one that is cut short, is
damaged or has bytes after its last gzip member. A gzip body is read with
every member that it has. That a body gave none is logged once, and that
body is not tried again while forebay runs: `forms` keeps in memory the last
10000 bodies that gave no identity form, or no Brotli form (below), and
tries one that it has forgotten once more. An origin's form without a byte,
as that of a 301 that has a `Content-Encoding` all the same, is not decoded
and gives an identity form without a byte.

An origin that sends a file that is compressed in itself, as a `.tar.gz`,
with `Content-Encoding: gzip` has said that the file is the tar, and the
identity form is the tar. `no-transform` keeps a response as it came.

forebay compresses an object, and gives it a Brotli form unless the origin's
form is one, when all of this holds:

- It is a 200.
- Its `Content-Type` is worth compressing: any `text/*`,
  `application/javascript`, `application/x-javascript`,
  `application/json`, `application/xml`, `application/wasm`, `font/ttf`,
  `font/otf`, or any type whose subtype ends in `+json` or `+xml`, such as
  `image/svg+xml`. The parameters of the type and its case do not count. An
  object without a `Content-Type` is not compressed.
- Its `Cache-Control` has no `no-transform`.
- Its identity form is at least 1 kB and at most 100 MB.

There is no setting for any of this. forebay does not compress again what
the origin compressed with Brotli, and it makes no gzip form.

Two jobs of `forms` make the forms that an object lacks, each one at a time
and from a queue of its own. The first makes the identity form from the
origin's form. It decodes in forebay itself, on one thread of its own at the
lowest priority, which takes a core only when no request wants it. The
second makes the Brotli form from the identity form, at quality 11 and with
a window of 4 MiB (22 bits). So an identity form waits for no Brotli form,
which takes minutes for a large body.

**forebay compresses in a process of its own, and never in the one that
answers requests.** Compression takes some 80 MB of memory for a large body.
An encoder that gets none, or that the kernel kills for what it has, takes
its process with it. The process is the program of the forebay that starts
it, by `/proc/self/exe`, also after an upgrade has replaced the file, and
runs with an option that `--help` does not name, under the name
`forebay-encoder`. It reads no configuration and opens no file of the cache.
The body comes to it by its standard input and the form goes back by its
standard output, in frames of at most 64 KiB, and each end checks what it
reads. Of forebay's files and sockets it has only standard error besides. It
gets a part of the body each time that it asks for one: so neither end waits
for the other to read, and forebay holds one part or one piece at a time.

It starts with the first Brotli form that waits, makes one after the other,
and ends when none has waited for 10 seconds, for which forebay closes its
input. It gives itself the lowest priority, and 1000 as its `oom_score_adj`,
with which the kernel takes it before all others when memory runs out. Where
the system refuses one of the two it goes on. It ignores SIGTERM, SIGINT and
SIGHUP, which a service manager or a terminal sends to all processes, and
ends when its input does, also in the middle of a form. So none is left when
forebay is killed.

A process that ends in the middle of a form, or that sends what cannot be
right, gives none. That is logged with how it ended, the body is not tried
again (above), and the next form gets a new process. When none can be
started, or it ends before it has asked for the body, the body is not to
blame: the form counts as failed, and forebay waits 10 seconds before it
starts a process for the next one.

A job writes each form into a file of its own under `tmp/`. That may
take long, and a 304 that refreshes the object meanwhile costs it nothing:
a 304 changes no byte of the body, so the form still fits. Then the job
writes the object again as every writer does: a file with a header of one
form more, the meta and the forms of the object as it is by then, and the
made form after them, all forms copied with `copy_file_range`. It makes
room as every writer does, and the object keeps its quota and
the times of its last use and its last failure, as no request asked for
it.

The file takes the name only if the object did not change while the job
wrote it again. When a 304 refreshed it in that time, the job writes it
again from the refreshed object, up to three times in all, and then gives it
up: the 304 has queued it again. A response that replaced the object, and
any removal of it, whatever removed it, wins at any time since the job read
the body, and so does a 304 after which the object is not to have the form:
the form is dropped. A job that fails is logged, unless that is for lack of
room (§10), and the object waits until something queues it again (below). So a
form that had no room is made when a request asks for it once there is some. A
job tries it once for each time that the object is queued, and never by itself.

The Brotli form is kept whatever its size. One that is not smaller than the
identity form is never sent (§5), and as it is there, the object is not
compressed again.

The queues of the jobs are in memory, and tell a variant from another of its
key by its names and values. An object that lacks a form that it is to have
joins one when it gets its name from a response, when a 304 has refreshed it,
and when no form of it answers a request (§5). It waits in one queue at a
time: in that for the identity form until it has one, and then in that for
the Brotli form.

A start queues the ones that it finds, in each of the two queues behind
those that a fetch or a request brings. An object that goes on into the
other queue keeps to the side that it came from. The start knows the objects
by the header and the meta, and reads no body for it.

## 9. Purge

`PURGE` with `Authorization: Bearer` and the token removes the object that
has the key of the request: its host, its path and its query. Where the key
has variants it removes them all, whatever the other headers of the request.
The answer is 204 whether there was one or not, 403 for another token or
none, and 405 without `[purge]`. It is 500 when an object cannot be removed.
A power failure just after the answer may bring an object back.

What forebay remembers of the responses for the key that were not stored
(§7) is forgotten.

Every fetch that runs for the key at that moment is cut off from it. It
stores nothing, it has nothing remembered or forgotten, and a request that
comes later joins none of them. Those who wait get what §7 gives them, with
nothing stored:

- The file, where the response would have been stored and is for their
  values, or a pass where its form does not answer them (§5). One who has
  other values looks the key up again (§7), and finds no names from a fetch
  that is cut off.
- The response itself, where it would not have been stored, for the request
  that started the fetch alone. The others ask the upstream themselves.
- After a 304 everyone asks the upstream, and after a failure nobody gets
  the object that was purged.

## 10. What forebay tells

Every response that comes from an object or from the upstream has a
`Cache-Status` header (RFC 9211) that says what happened: a hit and the time
it stays fresh, a miss and whether it was stored, a revalidation and how it
ended, a stale object and why, a pass and why, a part that the upstream was
asked for as the file was far from it, and whether the request joined a
fetch of another. What a miss says goes by the list of names that the
request goes by, that of the store or that of a head (§7). Where the list
has names and no variant is for the values of the request, it is
`fwd=vary-miss`, and otherwise a miss like any other. Where the list has
none and no object without names is there, it is `fwd=uri-miss`, also while
the store has variants by another list: an object that counts as absent says
what an absent one says, and never `fwd=stale`. A request that looked the
key up again (§7) says what it found the last time. A request that is passed
as no form of the object answers it (§5) has `fwd=vary-miss` and the status
of its own pass, and neither `stored` nor `collapsed`, also where it waited
for a fetch, and the log says a miss. While a failure holds back the next
fetch (§7), a request that no form answers has `fwd=vary-miss` too when it
gets the response of the fetch that it starts or joins, with `stored` and
`collapsed` as any request has them. Otherwise a request that gets the
response of the fetch for a stale object has `fwd=stale`, whether or not a
form of the object answered it. After a 304 `stored` says that the client
gets the object that this refreshed, and it is missing where the client gets
one that came during the fetch (§7). An object that came during a fetch that
then failed or is late has `detail=stale-if-error` as the one before it
would, also where it is fresh. A request that is passed for what forebay
remembers of a response that was not stored (§7) has `fwd=bypass` with
`detail=remembered`, and the log says a pass. A response that is not stored for
lack of room (§8) has the `fwd` of a miss or of a stale object with
`detail=no-room`, and so has that of each request that waited for it and is
passed, unless its own response has another reason not to be stored. The log
says a pass for all of these. A response that forebay makes
itself, such as the 404 without a route, has none.

forebay logs one line for each request on standard error: the method,
the host and the path, the status, what the cache did, the coding of the
form that was sent where it has one, the bytes and the time it took, and
the address that gave the response where the request waited for the
upstream. The status is `none` where the client was gone before the response
had a head, so every other status was sent. A client that closes its side within
the body of its request counts as gone. A request that asked for a
WebSocket has its line when the 101 is sent, and the end of the connection has
none.

Where something went wrong, the line has an `error`, which is one of these
words and never text of an origin or a client:

| `error` | What |
| --- | --- |
| `not-opened` | No connection to an address opened, or no address is up (§7). |
| `not-opened-in-time` | None opened in the 5 seconds. |
| `broken` | The connection broke before the head of a response had come. |
| `head-timeout` | The head did not come in its time, or the fetch is late. |
| `bad-response` | What came is no response that forebay can use: the head cannot be read, or it has a transfer coding or a switch of the protocol that forebay did not ask for. |
| `body-broken` | The body of the response broke off or cannot be read. |
| `body-timeout` | The body of the response stood still for too long. |
| `store` | A file of the store could not be read or written, and the body was cut. |
| `client-left` | The client was gone before its response was over. |
| `client-timeout` | The client stood still while it sent its body. |
| `client-bad-body` | The client sent a body that cannot be read. |

A stale object that a request gets as its fetch failed or is late has the word
for that, and so has one that it gets at once in the 10 seconds after a failure
(§7) by the if-error time. It has none where the origin answered with a 500,
502, 503 or 504: no word says that, and the line of a request that waited has
the address. Where the response is cut or the client leaves after that, the line
says this instead. forebay knows that a client left from what it could not give
to its HTTP library. The end of a response, which may still be on its way then,
counts as sent.

A fetch that fails has a warning where no line of a request says why, as when
it ran in the background or its clients have gone: the host and the path,
without the query, the address that was asked last, if one was, and the same
word, or the status where the origin answered with one of these four and the
address that gave it. The line
of a request that got a stale object for such a status does not name it, and so
the fetch has its warning. A fetch has one at most, which is written when the
last request that waited for the fetch is over. While an origin is down, the 10
seconds without a new fetch (§7) bound the warnings to one for each object in
that time, where its if-error time has not passed. An object that may be served
only while it is revalidated has a fetch, and so a warning, for each request
that comes when none runs.

forebay logs a line when an address goes down and one when it is back.
It does so too when an address fails a probe, with the `Host` and the path
of the probe, without its query, and with the status that came or the reason
why none did, and when the address is back by a good one. After an address
was down that begins anew: the good probe that it needs gives no line, and
one that is not good gives the line of a failure, also where the address had
failed the probe before. When forebay cannot send a probe it logs why, and
nothing more of that until it has sent one. When a name cannot be looked up
(§7) it logs why and whether the last addresses are used, and nothing more of
that until a lookup ends in its time again, which gives a line too.

When something is not stored for lack of room (§8) forebay logs that once, with
the reason: too little would be free, the files are a tenth above `size`, or a
write failed, with the error of the system. A form or a copy that has no room
counts here too. It logs that storing goes on with the first file that has room
10 seconds or more after the last one that had none. So small files that fit
among large ones that do not give no line each.

With `[metrics]` (§4) forebay answers a GET for `/metrics` on a listener of its
own, in the text format of Prometheus, version 0.0.4, and any other request
there with a 404. Whoever reaches that listener reads the metrics, which name
the routes and the upstreams with their addresses: it has no token and no TLS. A
request to it is neither logged nor counted. Every counter begins at zero with a
start, and these are all the metrics:

| Name | Type | What |
| --- | --- | --- |
| `forebay_requests_total{route, cache, status}` | counter | The requests of clients. |
| `forebay_request_duration_seconds{route, cache}` | histogram | The time from the head of a request to the head of its response. |
| `forebay_response_body_bytes_total{route, cache}` | counter | The bytes of the bodies that were sent, as they go. |
| `forebay_upstream_requests_total{address, result}` | counter | The requests to an address, each time that one is sent. |
| `forebay_upstream_duration_seconds{address}` | histogram | The time from when forebay begins a request to an address, and with it a connection where it needs one, to the head of its response. |
| `forebay_address_up{address}` | gauge | 1, or 0 while the address is down (§7). |
| `forebay_probe_passed{address, upstream}` | gauge | 1 where the address is up for the upstream by its probe (§7), and 0 where it fails the probe, is down, or has had no good one since it was. |
| `forebay_store_objects` | gauge | The objects in the store. |
| `forebay_store_bytes` | gauge | The sizes of their files together. |
| `forebay_store_size_bytes` | gauge | The `size` that they may have. |
| `forebay_quota_bytes{quota}` | gauge | The sizes together of the files that count to the quota (§8). |
| `forebay_quota_size_bytes{quota}` | gauge | The size of the quota, scaled down where it was (§4). |
| `forebay_store_evicted_objects_total` | counter | The objects that were removed to make room (§8), those past their keep time among them. |
| `forebay_store_refused_responses_total` | counter | The responses that were not stored for lack of room (§8). The requests that are passed as they waited for one are not counted, nor are forms and copies. One whose write failed is an error below. |
| `forebay_store_errors_total{kind}` | counter | What the system did not do with a file of the store: `read` for an object that could not be read or whose file is damaged (§8), and `write` for a file that could not be written or get its name and for an object that could not be removed. A file that is no object any more and could not be removed is only in the log, such as that of a variant that a new object displaced or one that a start was to remove. |
| `forebay_fetches` | gauge | The fetches that run, but for those that a purge cut off. |
| `forebay_websockets` | gauge | The connections of clients that carry a WebSocket. |
| `forebay_forms_queued` | gauge | The objects that wait for a form (§8). |
| `forebay_forms_made_total{coding}` | counter | The forms that forebay made, by `identity` and `br`. |
| `forebay_forms_failed_total` | counter | The forms that could not be made, also for lack of room. |
| `forebay_unstored_entries` | gauge | What forebay remembers of the responses that were not stored (§7). |
| `forebay_build_info{version}` | gauge | Always 1. |

- `route` is what the route matches on, as the file writes it: its `host`, its
  `path` and its `suffix` with a `*` before it, one behind the other, as in
  `www.example.com/pub/*.zip`. Several suffixes are divided by a comma, as in
  `mirror.example.com*.tar.zst,*.tar.zst.sig`. What a route does not have is
  left out, so one without a `host` begins with its path or with the `*` of its
  suffix, and one with none of the three is `*`. Routes that read the same are
  counted as one. The label is empty for a request that no route took, and so
  for one that was refused before its route was found (§5).
- `upstream` is the name of the upstream (§4). There is a series for each
  address of each upstream that has a probe and that a route names, the backups
  among them.
- `quota` is the name of a quota that a route names. One that no route names has
  no series.
- `cache` is what the log says that the cache did: `hit`, `stale`,
  `revalidated`, `miss`, `pass` or `purged`, and `none` where the log says
  nothing, as for a refusal.
- `status` is the class of the status, from `1xx` to `5xx`, and `none` where the
  client was gone before the response had a head, also when it left while it
  sent its body. A status above 599 counts as a `5xx`, as RFC 9110 has it
  understood.
- `result` is the class of the status of the response, `not_opened` when no
  connection opened, in time or at all, `timeout` when the head did not come in
  its time, and `broken` when what came is no response that forebay can use: the
  connection broke, the head cannot be read, or it has a transfer coding or a
  switch of the protocol that forebay did not ask for. A request that was given
  up before any of this, as its client left, is not counted, nor is one that got
  no response as its client did not send the body: it left, stood still or sent
  a chunk that cannot be read. A probe is no request here. The time is that of
  the responses alone.
- Each histogram has buckets up to 5, 10, 25, 50, 100, 250 and 500 ms, and up to
  1, 2.5, 5, 15 and 60 s.

A request is counted when its response has a head, and its bytes as they are
sent, so a long download shows while it runs. What a WebSocket carries after
its 101 is not counted. A request that forebay's HTTP library answers by itself
is neither counted nor logged, such as one whose head cannot be read, with a
400, or is too large, with a 431.

How many series there are is bounded by the routes, the upstreams, the
quotas and the addresses of the configuration. No label has anything that a
client sent, or that an origin did but for the class of its status. A route
has its series for a value of `cache` from the first request with that value
on, and then those of every `status`: so a dashboard sees the first error of
a route that has answered before, and a route has none for what it never
does. Every other series is there from the start.

On SIGTERM forebay stops listening, lets the requests in progress finish
and leaves. A connection that carries a WebSocket (§7) is no request in
progress: one open page must not hold a restart. forebay closes it at once,
and one that begins during the stop right after its 101. The listener of the
metrics stops with the other, and its connections are closed at once, whatever
is on them: nobody needs the metrics of a forebay that stops.

The jobs that make forms are abandoned at once and do not delay the stop:
forebay kills the process that compresses (§8) and waits for no form. The
next start finds again what was queued. Only where a job has written the
whole file does a stop wait for its sync, as it does for a fetch that ends:
the file has its name before another forebay takes the directory. A fetch
that is cut leaves a file under `tmp/` for the next start to remove, and
each job one or two. A stop does not wait for a probe.

When the kernel kills the process that compresses for want of memory,
forebay goes on, logs the form that failed and counts it. systemd stops all
of a unit then unless it has `OOMPolicy=continue`, as that of `examples/`
has.

A forebay that listens on an address of its own takes no connection from
then until the next one has read the directory (§8). That is as long as
the requests in progress take, and a client that comes meanwhile is
refused. A socket of systemd closes the gap. A socket unit holds the
address, and systemd hands its socket to each forebay that it starts, in
the way of `sd_listen_fds`. forebay takes one such socket, a TCP socket
that listens, and does not start with more than one or with one of another
kind. It stops as it does otherwise, and the socket stays open with
systemd: a connection that comes between a stop and the next start waits
there, and the forebay that starts answers it. So a client waits through a
restart, for as long as the stop and the start take, and is not refused.

On SIGHUP forebay reads its configuration and the token of a purge again.
The upstreams, the quotas, the routes and the token of the new file hold for
every request that comes from then on. A request in progress and a fetch that
runs end by the route that they began with, and a request that joins such a
fetch gets its response. A connection that carries a WebSocket goes on,
whatever the new file says. An address that a route of the new file has too
keeps what is known of it: that it is down, the tries to reach it, the last
addresses of its name, the connections that are kept (§7) and what is
counted of it. One that none has any more is forgotten when the requests of
before have ended, and a new one counts as up. A probe goes on with what it
found where an upstream that a route of the new file names has the same
address, `Host` and path, also with another interval, and ends at once
where none has. The turns of an upstream (§7) begin anew. What is counted
of a route goes on where the new file has one with the same label, and ends
where it has none, as what is counted of an address does that no route has
any more. An object stays as it was stored, with its quota by the name of
that, and gets the quota of its route with the next request for it (§8). A
file that a start would refuse, or one that has another `listen`, `[cache]`
or `[metrics]`, or has `[metrics]` where the start had none or the other way
round, changes nothing: forebay logs why and goes on as it was. It logs that
it took a file over, too.

`forebay --check` reads the configuration and the token as a start does,
opens nothing, and says by its exit status whether forebay can use them. A
unit runs it before it sends the signal, so that a file that forebay refuses
fails where the change was asked for. The check knows neither the forebay
that runs nor whether systemd hands over a socket. So a file with another
`listen`, `[cache]` or `[metrics]` passes it, and only the log says that it
was refused. One whose `listen` does not go with the socket passes it too,
and the next start refuses it.

## 11. Tests

- `policy` is tested by tables: a request and a response in, a decision
  out.
- `store` is tested in a temporary directory: write, follow, replace,
  refresh, also where the attribute is refused or damaged, remove, start
  again, and files that are cut short or damaged. What it does without room is
  tested with a disk whose free space and refusals the test says.
- The jobs of `forms` are tested with an object in, for each coding of the
  origin's form, and a file with the forms that it lacked out, with a body
  that gives no identity form, with a process that ends in the middle of a
  form, sends nonsense or cannot be started, with a new response and a purge
  that come while one runs and win, and with a 304 that comes then and costs
  it nothing. The process that compresses is a thread there, which runs the
  same code over the same pipes. That it starts, that it is gone after
  forebay and that forebay goes on without it is tested with the program.
- forebay as a whole is tested in one process against an origin that the
  test scripts, with a clock that the test moves. The cases are the lines of
  this document: one request to the origin for many clients, a stale
  object while the origin is down a month later, a hit after a restart
  with the right `Age`, and each value of a header that a `Vary` names
  answered by its own variant and never by another, also where the requests
  waited for the same first response.

## 12. Milestones

1. **Store and serve.** The configuration, the routes, the pass, `policy`,
   the store with its start, the fetch with its followers, the hit, and
   `Cache-Status`. Done when a second forebay started on the directory of
   the first answers from it with the origin gone.
2. **Stale.** Revalidation and the 304, the client's conditions, the
   stale response while a revalidation runs and when a fetch fails or is
   late.
3. **Bounds.** Eviction and purge.
4. **Addresses.** An upstream of more than one address: the order, the
   next address after a failure, and the addresses that are down.
5. **Range.** A part of a body from the file, the pass for a part that
   the file is far from, and a part of a response that is not stored.
6. **Origins of others.** A route by the end of a path, a lifetime and
   the times to serve stale for the responses that give none, the times
   that a fetch has, and for each address its own name as `Host`.
7. **Restarts.** A socket that systemd hands over, so that a restart
   refuses no connection, and a configuration that is read again without
   one.
8. **What goes first.** Quotas that routes share, and an eviction that spares
   what is within them.
9. **Forms.** The body of an object in more than one content coding in its
   one file, and the Brotli form that forebay makes of what is worth
   compressing.
10. **Codings from the upstream.** A fetch that asks for the codings that
    its request accepts, a response with gzip or Brotli that is stored as
    it came, the identity form that forebay makes of it, and the pass for
    a request that no form that is there answers.
11. **Variants.** A response whose `Vary` names other request headers than
    `Accept-Encoding`, stored for the values that a request has for them,
    with a fetch for each variant, a bound on how many a key has, and a
    purge that takes them all.
12. **Addresses, further.** The addresses of an upstream in turn, backups
    that are asked after them, and a pass of any method that goes on to the
    next address when no connection opened.
13. **Probes.** A request of forebay's own to each address of an upstream, by
    whose answers an address gets no requests to the upstream and gets them
    again.
14. **What is not stored, remembered.** The requests whose last response was
    not stored are passed at once, without waiting for one another, until it
    is asked again whether that still holds.
15. **WebSocket.** The request that asks for one, the 101, and the bytes in
    both directions after it.
16. **Metrics.** What forebay counts of the requests by route, of the
    addresses, of the store and of what is in work, on a listener of its own.
17. **Upstreams by name.** An upstream that the file describes once, with its
    addresses, their order and its probe, for every route that names it.

After the third the prototype is tried in front of a real origin and
measured against an established cache. The fourth is what that trial asks
for first. The fifth is what a client needs that seeks in audio or video,
or takes up a download where it broke off. The sixth is what files take
that servers of others hold: such a server gives no lifetime, and is known
by a name of its own. The seventh is for a front proxy that has no other
server to go to while forebay is away: every client of it meets a restart.
The eighth is for a cache that large files share with small ones, which
they would push out. The ninth is for origins that send their files
uncompressed, where the front proxy otherwise compresses each response anew
and at its fastest level. The tenth is for origins that compress what they
send: a response that is not stored, as most of an application are, reaches the
client compressed, and one that is stored does so before forebay has made a
form. The eleventh is for responses that an application makes by a request
header, such as the `Origin` of a page that asks or the language of a reader.
The twelfth is for an application on several servers, which share the
requests, and one of which may restart while a user sends a form. The
thirteenth is for an application whose server takes connections and no
longer answers them well. The fourteenth is for an application whose
responses to one URL are each for one reader: without it, each of them waits
for the response to another first. The fifteenth is for an application that
pushes to its clients over a WebSocket, which otherwise could not stand
behind forebay. The sixteenth is for one who runs forebay, and sees what it
does under load without reading every line of the log. The seventeenth is for
routes that differ in what forebay stores and send their requests to the same
servers.

## 13. Later

Ideas, in no order. None is designed, and any may change or be dropped.
Each says where it would meet the code that the prototype has.

- **The addresses of an upstream otherwise**, as settings of an
  `[upstream.NAME]`. Turns by weight; the address
  with the fewest requests in work; the requests of one client kept at one
  address; a `Host` that is written out for each address. `fetch` asks an
  upstream for an address, and all of this is behind that call.
- **More of probes.** An address taken out by the responses to the requests
  of clients; a probe with another method, with headers or with a body that
  is expected; the 5 seconds, and how many probes take an address out or
  put it back, as settings. The first is for `upstream`, which `fetch` tells
  of what an address did, and the rest is for `probe`.
- **The upstream otherwise**, in its `[upstream.NAME]` too: TLS, a `Host` of
  its own, the time to open a connection as a setting, more tries of a fetch.
- **More of forms.** Zstandard forms; a gzip form of forebay's own; a
  Brotli form of forebay's quality in place of the origin's; an identity
  form above 100 MB; the types, the bounds and the quality as settings; a
  route whose objects forebay does not compress. `policy` decides all of
  it but the quality, and `forms` makes the forms.
- **Settings of a route** that change a decision of `policy`: a key without
  the query, or without some of its parameters; a rule for `Cookie` or
  another header that a `Vary` names, such as one that takes single cookies
  or ignores the header; a floor, a cap or a fixed value for each of the
  four times, also against what the origin says; a lifetime for a status
  other than 200; headers to drop; a page for an error; the largest object
  to store; a list of quotas, of which the first whose `max_object` fits takes
  an object.
- **A script**, in Rhai, for what settings cannot say. A route names a
  function for a decision of §3. The function gets the request, the
  response where there is one and the decision that the rules took, and
  returns it changed. A third kind of decision answers without the
  upstream: a redirect, a fixed response. A script does no I/O and cannot
  wait, so the path of a request stays forebay's own. **Open**: whether
  the configuration itself becomes a script.
- **Purge**: a soft one, which makes an object stale and keeps it for a
  revalidation or an error; by tag, with the time each tag was last
  purged, compared at the lookup; by prefix, by host and of everything, in
  the same way; a listener of its own.
- **The store**: a journal of the index, so that a start reads no directory, or
  a start that listens at once and reads the directory behind; the heads and
  the small bodies of what is used most in memory; reads that take no thread
  when the page is in memory; a bound for a body without a length that uses up
  the floor of free space; another order of eviction, such as SIEVE; the most
  variants of a key as a setting; parts of an object stored without the whole.
- **HTTP**: more statuses; several ranges in one request; a `Range` with an
  `If-Match` or an `If-Unmodified-Since` answered from an object that has
  that very validator; an object made stale by a POST to its URL;
  `CDN-Cache-Control`; HTTP/2 from the front proxy; the PROXY protocol.
- **Operation**: a `size` of the cache that changes without a restart.
- **The rules of the front proxy.** The front proxy keeps TLS, HTTP/2 and
  HTTP/3, and what is not HTTP, and sends every HTTP request to forebay as
  its one backend. What it decided moves here: which upstream takes a host
  and a path, redirects, fixed responses, changed paths and headers. A
  route matches in more ways, by an exact path, a pattern or several
  hosts, and may do something other than send to an upstream. A route may
  turn the cache off, and every request of it is then a pass. These are
  more kinds of route and more decisions at the request, and `fetch` and
  the store do not change. It asks for another idea of this list first: a
  start that listens at once. Every site then waits
  on forebay, where a cache alone can be gone around when it fails, so a
  host moves when what it needs is there, one at a time.
- **In place of the front proxy.** A listener with TLS, certificates read
  from files and read again on a signal, and HTTP/2. Limits on what a slow
  or hostile client may hold. TCP passed through for what is not HTTP.
  HTTP/3 last. The request and what is known of its connection reach
  `handler` as they do today.
