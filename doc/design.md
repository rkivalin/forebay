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
  response, a stale one included, and an origin that fails does not take
  away what the cache may still serve.
- Many requests for one missing object cost the origin one request.
- The path of a hit stays short. The prototype is not tuned, but it makes
  no choice that tuning would have to undo.

The prototype speaks plain HTTP/1.1 to a front proxy that it trusts. It
does not terminate TLS, and it is not for a listener that the internet
reaches.

## 2. Terms

- The **upstream** of a route is the origin that it sends requests to. It
  has one **address** or several: servers that give the same answers.
- An **object** is a stored response. Its **key** is what a request must
  share with it to be answered by it.
- A **form** is the body of an object in one content coding or without one.
  The **identity form** is the one without, and a form with a coding is any
  other. An object has the form that the origin sent, which is always the
  identity form, as no response with a `Content-Encoding` is stored (§6),
  and may have forms that forebay made from it.
- An object is **fresh** until a time that its headers give, or its route
  where they give none, and **stale** after it.
- A **validator** is the `ETag` or `Last-Modified` of an object. A
  **revalidation** asks the upstream whether the object still stands, and
  a 304 says that it does.
- A **fetch** is a request to the upstream whose response may be stored.
- A **pass** is a request that goes to the upstream and back with no part
  of the cache involved.
- A **hit** is answered from an object, and a **miss** has none to be
  answered from.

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
index     what is stored, in memory: times, sizes, eviction
upstream  the addresses of the upstreams, and which of them are down
fetch     requests to the upstream, one per key at a time
forms     the forms that the origin did not send: the queue and the job (§8)
handler   one request, from the route to the response
```

Two rules shape the rest.

**A client reads a cacheable response from the store, never from the
upstream connection.** A fetch is a task of its own. It writes a file, and
every client that wants the object follows the file as it grows, the first
as much as the tenth. So a miss, a miss that joins another and a
revalidation in the background are one path. The only other path is the
pass, which a response that may not be stored takes too (§7).

**A decision is a value.** The rules are functions of `policy`, and
`handler`, `fetch` and `forms` act on what they return. Two of them are the
ones that a setting of a route, and later a script, will change. One takes
a request and says whether it is looked up or passed, and under what key.
The other takes a request and a response and says whether the response is
stored, when it was born and the four times of §6. The rest say what an
object is at a given time, whether a client's conditions match it, which
part of it a request asks for and whether a file is near enough to that
part, what a response means to a fetch, which objects forebay compresses,
which form a request gets, and what headers a form has. A setting or a
script changes a decision and never the code that acts on it. The first
such settings are the `lifetime` of a route and its two times to serve
stale (§4), which the decision on a response takes.

The time comes from a clock that is handed in. A test moves it by a month
without waiting.

`server` gives `handler` a request and what it knows of the connection:
the peer's address and whether the listener is trusted. Another kind of
listener would give the same.

## 4. Configuration

```toml
listen = "127.0.0.1:6081"

[cache]
dir = "/var/cache/forebay"
size = "5GB"

[purge]
token_file = "/etc/forebay/purge-token"

[[route]]
host = "www.example.com"
upstream = ["192.0.2.10:8080", "192.0.2.20:8080"]

[[route]]
host = "files.example.com"
path = "/pub/"
upstream = "192.0.2.11:8080"

[[route]]
host = "mirror.example.com"
suffix = [".tar.zst", ".tar.zst.sig"]
upstream = ["mirror.example.net:80", "mirror.example.org:80"]
upstream_host = "address"
lifetime = "365d"
eviction_order = -1

[[route]]
host = "mirror.example.com"
upstream = ["mirror.example.net:80", "mirror.example.org:80"]
upstream_host = "address"
lifetime = "0s"
stale_if_error = "1d"
late_after = "8s"
```

- `listen` is the address that forebay listens on. It is left out where
  systemd hands forebay a socket (§10), and forebay listens there. A
  configuration with `listen` where there is such a socket is refused, and
  so is one without it where there is none: one place says where forebay
  listens.
- forebay reads the file at its start, and again when it is told to
  (§10). The routes and `[purge]` are then those of the new file. `listen`
  and `[cache]` are of the start, and a file that has them otherwise is
  refused whole when it is read again.
- A route matches on `host`, compared whole, without a port and without
  regard to case, on `path` as a prefix, on `suffix` as an end, or on any
  of them together. `suffix` is one text or a list of them, and the path
  must end with one. `path` and `suffix` are compared with the path as it
  came, with regard to case and without the query. A route with none of
  the three takes every request. The first route in the file that matches
  takes the request, and a request that no route takes gets a 404.
- An upstream is one address or a list of them. An address is a name or
  an IP address with a port, spoken to in plain HTTP/1.1 over connections
  that are kept and reused. A name is resolved when a connection is made. A
  connection that carried a HEAD is not used again: an upstream that sends a
  body to a HEAD would have it taken for the next response.
- A request goes to the first address of the list that is up, and §7 says
  when it goes on to the next one and when an address is down. An empty
  list is refused, and so is one that names an address twice.
- The upstream gets the host of the request as `Host`. With
  `upstream_host = "address"` each address gets its own instead: its name
  as the route writes it, or its IP address, with the port unless that is
  80. It is for addresses that are servers of others, each known by a name
  of its own. The default is `"request"`. The key (§5) has the host of the
  request in both cases, so an object is the same one whichever address
  gave it.
- `lifetime` is how long a 200 of the route is fresh when it does not say
  so itself (§6): a whole number of seconds, minutes, hours or days, as in
  `"90s"`, `"15m"`, `"12h"` and `"365d"`. With `"0s"` such a response is
  stale at once. It is stored only if it has a validator or may be served
  stale, and unless it is served stale a request for it has the upstream
  asked: whether it still stands, or for all of it again where it has no
  validator. Without `lifetime` it is not stored.
- `stale_while_revalidate` and `stale_if_error` are for how long a
  response of the route may be served stale, as by the directive of that
  name, when its `Cache-Control` has none (§6). They are written as
  `lifetime` is.
- `eviction_order` says whose objects go first when room is needed (§8):
  those of the route with the lowest number. It is a whole number, 0
  unless the route says otherwise, and may be below 0.
- `head_timeout` is how long the head of a response has to arrive,
  counted from when the request began or its body last moved, and
  `body_timeout` is how long a body may stand still. Each is 60 seconds
  unless the route says otherwise. `late_after` is when a fetch is late
  (§7), and is 15 seconds unless the route says otherwise. The three are
  written as `lifetime` is, and zero is refused. More than a year counts
  as a year.
- A connection to the upstream has 5 seconds to open. That is fixed: it is
  of an address, and an address is the same one in every route that names
  it (§7). Looking up a name and opening the connection count into the
  time of the head. So a `head_timeout` of 5 seconds or less is refused:
  it would always end before an address that takes no connection is found
  out, and the request would never go on to the next. One that is little
  longer can still end first, where a name is slow to look up or has
  addresses of both families, each of which has the 5 seconds.
- forebay makes `dir` when it is not there, and writes a file
  `forebay_marker` into a directory that it made or found empty. It does
  not start on a directory that has anything in it and no such file: a
  start removes what it finds there and does not know (§8), and a wrong
  `dir` must not cost another program its files. It holds a lock on the
  file while it runs, so a second forebay does not start on the same
  directory.
- `size` bounds the sum of the sizes of the object files, and has no
  default. 1 GB is 1000000000 bytes, and `GiB` is accepted too. A response
  whose body is larger than a tenth of `size` is not stored (§6).
- Without `[purge]` nothing can be purged. The token is what the file
  holds, without a newline at its end.

## 5. A request

1. A CONNECT gets a 501. A request gets a 400 when its target is neither
   a path nor a URI, and when it does not name its host: it has no
   `Host`, in HTTP/1.0 too, more than one, or one that is not a host
   with an optional port. Where the target is a URI, its host is the
   host of the request, and the upstream gets it as `Host`, unless the
   route gives each address its own (§4).
2. The route is found.
3. A `PURGE` is handled by §9.
4. The request is passed when its method is not GET or HEAD, when it has
   an `Authorization` header, when it has a body, when its `Connection`
   names a header of the request itself, or when it is a GET with a
   `Range` and an `If-Match` or an `If-Unmodified-Since` (both below). A
   pass streams both bodies and stores nothing.
5. The key is the host in lower case, with its port if it has one, the
   path and the query, as they came. A HEAD has the key of the GET.
6. The index is asked for the object, and its times decide:

   | The object is | The client gets | A fetch |
   | --- | --- | --- |
   | fresh | the object | none |
   | stale, and may be served while it is revalidated | the object | one, in the background, unless one runs |
   | stale otherwise, or absent | what the fetch gives (§7) | the one that runs, or a new one |

   A HEAD for an absent object is passed and starts no fetch.

An object is sent with its stored status and headers, but for `Vary` and
what the form changes (both below), with an `Age` that is computed and a
`Cache-Status` (§10). A stored 200 answers a client's `If-None-Match`, and
without one its `If-Modified-Since`, with a 304 when they match, also while
the object is still being written. A HEAD gets no body, whatever answers
it.

A request gets the smallest form of the object that it accepts where that
is smaller than the identity form, and the identity form otherwise. It
accepts a coding that its `Accept-Encoding` names with a weight above zero,
and any coding when the header has `*` with a weight above zero and does
not name that coding with zero. A weight that cannot be read counts as zero,
a coding that is named more than once is accepted only where no member gives
it zero, and `x-gzip` is gzip. A request without `Accept-Encoding` accepts
no coding. That departs from RFC 9110, which lets a server choose any
coding then, and it is what servers do. A request that accepts no form of
the object, such as one with `identity;q=0` where there is no smaller
Brotli form, gets the identity form: forebay answers no 406. While an
object is written from a response it has the origin's form alone, and
everyone who follows the file gets that.

The stored headers are the origin's, and what a form changes is made when
it is sent:

- A form with a coding has its `Content-Encoding` and the `Content-Length`
  of its bytes.
- The form that the origin sent has the origin's `ETag` as it is. A form
  that forebay made has it weak, as its bytes are others: `"abc"` becomes
  `W/"abc"`, and a weak one stays. Without an `ETag` there is none. A
  revalidation sends the upstream the origin's own (§6). `Last-Modified` is
  the same for every form.
- A form that forebay made is sent without the origin's `Content-MD5`,
  `Content-Digest`, `Repr-Digest` and `Digest`, which are of other bytes.

A 200, a 206 or a 304 from an object that is a 200 of a type that forebay
compresses and has no `no-transform` (§8) names `Accept-Encoding` in its
`Vary`. A 416 has no headers of the object, and so no `Vary`. forebay adds
the name unless the origin's `Vary` has it, and writes one `Vary` line. It
does so whatever the size of the object and whether the Brotli form is
there or not, on a miss too, as the next response for the URL may have
another coding.

`If-None-Match` is compared weakly, so a 304 answers whichever form the
client has. The 304 has the `ETag` of the form that the request would have
got. A HEAD that an object answers gets the headers of the form that the
GET would get.

A GET may ask for a part of the body with `Range`: one range of bytes,
given by its first and its last byte, by its first byte alone, or as a
number of bytes at the end. An object that is a 200 answers with a 206,
which has the headers of the object and a `Content-Range`, or with a 416
when no byte of the body is in the part. A 304 goes before both. A request
with a `Range` always gets the identity form, whatever it accepts, as the
bytes of a part are counted in one form. In four cases the client gets the
whole of it instead of a part, as RFC 9110 allows:

- The `Range` is anything else, such as several ranges or another unit.
- The length of the body is not known: the object is still being written
  from a response that had no `Content-Length`.
- The body is empty.
- The request has an `If-Range` that is neither the `ETag` of the identity
  form, which must not be weak, nor its `Last-Modified`, which must be at
  least a second before its `Date`. No date holds for an object that is a
  200 of a type that forebay compresses and has no `no-transform`, whatever
  its size: `Last-Modified` is the same for every form, and the client may
  hold the bytes of another one.

The whole of the identity form of an object that is a 200 and a part of it
are sent with `Accept-Ranges: bytes`, to a HEAD too. No other response from
an object has an `Accept-Ranges`, and so none in a form with a coding: its
bytes are not the ones that a `Range` counts.

A part is read from the file of the object, where it waits for the bytes
that are not written yet. It is read there when it begins no more than
8 MB beyond what the file has. Otherwise the request is passed with its
`Range`: a client does not wait for a large body to arrive up to the part
that it wants. So what is there decides:

- An object in the store has its whole body, and a part of it is always
  read from the file. So is a part of an object that a 304 has refreshed,
  while its body is still copied.
- A file that a fetch writes has what is written so far.
- Where no fetch writes a file for the key, there is nothing. A part that
  begins within the first 8 MB starts a fetch or joins one, as any
  request does. One that begins later, or is counted from the end, is
  passed and starts no fetch.

A request for a stale object that waits for a fetch (step 6) waits for it
whatever part it asks for, as a 304 costs no body, and the rule holds for
what the fetch gives (§7).

A GET that was looked up and is passed with a `Range` asks the upstream
for `Accept-Encoding: identity`, as a fetch does: the client counts its
bytes in the identity form. Any other pass sends a `Range` on as it came.

A GET with a `Range` and an `If-Match` or an `If-Unmodified-Since` is
passed. With them a client asks whether the part that it has is still a
part of the current response, and only the origin knows: the object may
be older than what the client has. RFC 9111 leaves both to the origin,
and forebay answers no 412 of its own.

In both directions forebay removes the headers of the connection:
`Connection` and what it names, `Keep-Alive`, `TE`, `Trailer`,
`Transfer-Encoding`, `Upgrade`, `Proxy-Connection`, `Proxy-Authenticate`
and `Proxy-Authorization`. So it carries no WebSocket. A `Host` stays,
whatever `Connection` names: the one that step 1 says. Every other header
of the front proxy goes to the upstream as it came, `X-Forwarded-For`
among them.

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
without the client's conditions and `Range`, and with `Accept-Encoding:
identity`. A revalidation adds `If-None-Match` and `If-Modified-Since`
from the object's validators.

A response is stored when all of this holds:

- Its status is 200, 301, 308, 404 or 410.
- Its `Cache-Control` has neither `no-store` nor `private`, and can be
  read: one that is not a list of directives, such as one with a stray
  quote, keeps the response out, as forebay does not guess what it
  forbids.
- It has no `Set-Cookie`.
- It has no `Content-Encoding`, and no `Vary` other than
  `Accept-Encoding`.
- It says how long it is fresh, with `s-maxage`, `max-age` or `Expires`,
  or it says `no-cache`, or it is a 200 and its route has a `lifetime`
  (§4). A response that says none of these and gets none from its route is
  not stored: forebay does not guess a lifetime.
- It could be used again: its keep time, below, is after the time when
  its head arrived. That is, it is fresh for some time, or may be served
  stale for some time, or has a validator and is not more than 7 days
  past both.
- Its body is not larger than a tenth of `size`, as far as its
  `Content-Length` says. A body without one is measured as it arrives
  (§7).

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
everyone who asks. A request with a `Cookie` is looked up like any other,
and the key has no cookie: a page that an origin makes for one reader would
be stored, unless a line of the list above keeps it out, and the next reader
could get it.

## 7. The fetch

At most one fetch runs for a key. A request that needs one joins the one
that runs or starts one, and waits for what it gives. A fetch outlives the
request that started it: a client that goes away stops nothing.

When the head of the response has arrived, the fetch is one of these:

- **Stored.** The response may be stored. Its head is written to a
  temporary file and the body follows as it arrives. Everyone who waits
  reads that file as it grows (§8). At the end the file becomes the
  object, in place of the one before.
- **Refreshed.** A 304 answered a revalidation. Its headers are laid over
  the object's own, except those that describe the stored body, such as
  `Content-Length`, and the result is judged by §6 as a response is, with
  the settings of its route. If it may be stored, the object is written
  again with it and with new times, every form copied from the old file,
  and everyone who waits reads the new file as it is written. Where the 304
  makes it an object that forebay does not compress (§8), only the form
  that the origin sent is copied. The lengths of the forms are known from
  the old file, so a reader of any of them waits for its bytes. If it may
  not be stored, the object is removed and everyone who waits asks the
  upstream itself, as a pass.
- **Not stored.** The response may not be stored. It goes, as it comes, to
  the request that started the fetch, if that one still waits. Every other
  request that waits asks the upstream itself, as a pass. The object that
  was there is removed: the origin gave another answer.
- **Failed.** No response came: the connection did not open, broke or
  timed out. A 500, 502, 503 or 504 is a failure too. The object that was
  there stays in every case. Who waits gets it if its if-error time has
  not passed. Otherwise a 5xx goes to the request that started the fetch
  and the others ask the upstream themselves, and with no response at all
  everyone gets a 502, or a 504 after a timeout.

A response that is not stored answers the `Range` of the request that
started the fetch as an object does (§5), where it is a 200 with a
`Content-Length`: with a 206, with a 416 or whole. For a 206 forebay
drops the bytes before the part as they arrive and reads none after it,
which closes the connection to the upstream unless the rest has arrived
already. It drops no more than 8 MB: for a part that begins later, the
response is dropped and the request is passed.

A fetch that fails after the body began removes its temporary file, and
the clients that read it lose their connection: the response that they
were promised cannot be completed. It is a failure like the others, and
the object that was there stays.

A body without a `Content-Length` that grows larger than a tenth of `size`
is still written to its end, for those who read it. Then its file is
removed and nothing is stored, and the object that was there is removed, as
for a response that may not be stored.

After a failure no new fetch starts for that key for 10 seconds if the
object may still be served by its if-error time: requests get the object
at once. Without this every request would wait for an origin that is down
before it got the stale object.

A fetch for an object that is there is **late** when the head of a
response has not arrived by the `late_after` of its route, counted from
when the fetch started: 15 seconds unless the route says otherwise (§4).
If the object's if-error time has not passed then, everyone who waits gets
the object, and so does every request that comes while the fetch still
runs. The fetch goes on behind them, and what it gives in the end counts
as above: it may store, refresh or remove the object, and when it fails,
the 10 seconds begin. So an origin that takes a request and does not
answer costs a client that time, and not the time that the head has. A
route whose clients give up sooner than that has a shorter one. An object
whose if-error time has passed is not served so, and its requests wait for
the fetch. Neither is a fetch late that a purge has cut off (§9): the
object is gone for those who wait.

A fetch whose connection breaks before the head of a response has arrived
is sent once more to the same address, on a new connection. The upstream
may have closed a connection that forebay kept just as the request was
written to it, and forebay cannot tell that from an upstream that broke
off over the request. A fetch is a GET without a body, so asking twice
does no harm. A pass that is a GET or a HEAD without a body is sent once
more in the same way. Any other pass is sent again only when nothing of
it was written yet.

A fetch goes on to the next address of its upstream that is up in two
cases: the connection to an address did not open, or the address answered
with a 502, 503 or 504, which says that this server cannot answer now and
nothing about the others. Each address is asked once at most, in the order
of the list. What the fetch gives is the last response that came, and it
is without a response only when no address gave one. Nothing else moves a
fetch on: not a head that does not come in its time, not a connection that
broke twice, and not a 500. A pass that is a GET or a HEAD without a body
goes on in the same way. Any other pass goes to the first address that is
up and to no other.

An address is **down** from the moment a connection to it does not open,
for whatever request, and no request is sent to it while it is. What
counts is what the address did: it refused the connection, it could not
be reached, or it left the connection unanswered for the 5 seconds. A
connection that forebay could not make for a reason of its own, such as
no file descriptor left or a name that it could not look up, says nothing
about the address: the request goes on as after any connection that did
not open, and the address stays up.

forebay tries by itself to open a connection to an address that is down,
2 seconds after the last one failed, and the first one that opens puts
the address back. An address is the same one in every route that names
it: when a request of one route finds it down, it is down for all. When
every address of an upstream is down, a request is answered at once, as
one whose connection did not open: a fetch has failed, and a pass gets a
502. An address that opens connections and answers with errors is not
down, and each request that may go on finds that out for itself.

Apart from a fetch that is late, the upstream's timeouts are the only
limit on how long a request waits for a fetch. The 5 seconds to open and
the time of the head count anew for each address that is asked, and for a
request that is sent once more.

## 8. The store

```
<dir>/forebay_marker              what marks the directory, and its lock
<dir>/objects/<2 hex>/<32 hex>    an object
<dir>/tmp/<random>                a file that is being written
```

The name of an object is 128 bits of the SHA-256 of its key, and the
directory is its first byte.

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
the number of forms is zero. The first place is the form that the origin
sent, and its length is written when its body has ended. Where a form
begins follows from the lengths before it, and the header, the meta and the
forms together are as long as the file.

The meta has the key, the place for a variant, when the object was born,
its four times, the status and the headers. The headers are the origin's,
whatever forms the file has. The place for a variant is for the request
headers that a `Vary` names (§13): their number, and for each its name,
whether the request had it, and its value. The number is zero in every file
that forebay writes.

forebay writes the identity form first and at most a Brotli form after it.
The format has room for more, and a file that uses it was written by rules
that this forebay does not have, so a start removes it (below). The
encoding is forebay's own and may change: a file of another version is not
read, and is removed at start.

**A file never changes once it has its name.** It is written under `tmp/`,
synced, and renamed into place, and that is the only way an object comes
to be: from a response, from a 304, which copies the forms of the old file
into a new one with `copy_file_range`, and from the job that adds a form
(below), which copies the identity form so. Removing an object unlinks its
file. A client that reads a file keeps reading it after it is replaced or
removed. So nothing locks a file, and no file is half an object.

A file under `tmp/` has a writer and any number of readers. The writer
says how many bytes it has written and when it has finished. A reader
reads up to there and waits for more. It reads one form, may begin anywhere
in it, and may end before it does.

The sync costs the client nothing, as it comes after the last byte has
been written and the clients follow the file. Without it a power failure
could leave a file of the right length and the wrong content.

The index holds, for each object in memory, the hash of its key, its size,
when it was born, its four times, its `eviction_order`, when it was last
used and when a fetch for it last failed. The size is that of the file, with
all its forms, and the index knows nothing else of them. A hit reads the
header, the meta and a form from the file, and compares the key in the meta
with its own: on a difference the object is treated as absent.

At start forebay finds the file `forebay_marker` or writes it, and takes
the lock on it (§4), before it changes anything else. A directory that
it may not use, or that another forebay holds, is left as it was. Then
it empties `tmp/`, reads the header and the meta of every file under
`objects/` and fills the index. It removes a file that is not an object,
one of another version, one whose length is not what its header says and
one past its keep time. It removes one that has anything but what forebay
writes, too: a number of forms outside 1 to 4, a coding that it does not
know or one that is there twice, a first form that is not the identity
form, another form after it than a Brotli form, a place beyond the number
of forms or one of the three bytes that are not used that is not zero, or a
variant that is not empty. A file that the system does not let it read
stays, and is logged. It listens when that is done.

When the files together pass `size`, forebay removes objects until they
are at nine tenths of it: first those past their keep time, then those
with the lowest `eviction_order` (§4), and among these the ones that were
used longest ago. So an object goes for room only when none with a lower
number is left, and a route with a low number may keep nothing while the
others fill the cache. The room that is made is the same whatever the
numbers are: where the objects of the low numbers are not enough to come
down to nine tenths, those of the next go too. A hit writes the time of
use without a lock. A new object counts as last used when its body ended,
and after a restart an object counts as last used when it was born.

An object has the `eviction_order` of the route that the last request for
it took. The number is in the index and not in the file: at a start an
object gets that of the route that takes its key, and goes before all
others when no route does. So after a configuration that was read again
(§10), an object that no request asks for keeps the number that it had
until the next start.

forebay compresses an object, and gives it a Brotli form, when all of this
holds:

- It is a 200.
- Its `Content-Type` is worth compressing: any `text/*`,
  `application/javascript`, `application/x-javascript`,
  `application/json`, `application/xml`, `application/wasm`, `font/ttf`,
  `font/otf`, or any type whose subtype ends in `+json` or `+xml`, such as
  `image/svg+xml`. The parameters of the type and its case do not count. An
  object without a `Content-Type` is not compressed.
- Its `Cache-Control` has no `no-transform`.
- Its identity form is at least 1 kB and at most 100 MB.

There is no setting for any of this. A job of `forms` makes the form, with
Brotli at quality 11 and a window of 4 MiB (22 bits). One job runs at a
time, on one thread of its own at the lowest priority: it takes a core only
when no request wants it.

The job reads the identity form and writes the Brotli form into a file of
its own under `tmp/`. That may take long, and a 304 that refreshes the
object meanwhile costs it nothing: a 304 changes no byte of the body, so
the form still fits. Then the job writes the object again as every writer
does: a file with a header of two forms, the meta and the identity form of
the object as it is by then, and the Brotli form after them, both forms
copied with `copy_file_range`. It makes room as every writer does, and the
object keeps its `eviction_order` and the times of its last use and its
last failure, as no request asked for it.

The file takes the name only if the object did not change while the job
wrote it again. When a 304 refreshed it in that time, the job writes it
again from the refreshed object, up to three times in all, and then gives
it up: the 304 has queued it again. A response that replaced the object, a
purge or the eviction wins at any time since the job read the identity
form, and so does a 304 that made it an object that forebay does not
compress: the Brotli form is dropped. A job that fails, as on a full disk,
is logged, and the object waits for the next 304 or the next start to queue
it.

The Brotli form is kept whatever its size. One that is not smaller than the
identity form is never sent (§5), and as it is there, the object is not
compressed again.

The queue of the job is in memory. An object that forebay compresses and
that has no Brotli form joins it when it gets its name from a response, or
from a 304 that refreshed it. A start queues the ones that it finds, behind
those that a fetch brings. It knows them by the header and the meta, and
reads no body for it.

## 9. Purge

`PURGE` with `Authorization: Bearer` and the token removes the object that
has the key of the request: its host, its path and its query. The answer
is 204 whether there was one or not, 403 for another token or none, and
405 without `[purge]`. It is 500 when the object cannot be removed. A power
failure just after the answer may bring the object back.

A fetch that runs for the key at that moment is cut off from it. It stores
nothing, and a request that comes later starts a new fetch. Those who wait
for it get its response, or ask the upstream themselves if it was a 304.

## 10. What forebay tells

Every response that comes from an object or from the upstream has a
`Cache-Status` header (RFC 9211) that says what happened: a hit and the
time it stays fresh, a miss and whether it was stored, a revalidation and
how it ended, a stale object and why, a pass and why, a part that the
upstream was asked for as the file was far from it, and whether the
request joined a fetch of another. A response that forebay makes itself,
such as the 404 without a route, has none.

forebay logs one line for each request on standard error: the method,
the host and the path, the status, what the cache did, the coding of the
form that was sent where it has one, the bytes and the time it took, and
the address that gave the response where the request waited for the
upstream. It logs a line when an address goes down and one when it is back.

On SIGTERM forebay stops listening, lets the requests in progress finish
and leaves. The job that makes a form is abandoned at once and does not
delay the stop, and the next start finds again what was queued (§8). Only
where the job has written the whole file does a stop wait for its sync, as
it does for a fetch that ends: the file has its name before another forebay
takes the directory. A fetch that is cut leaves a file under `tmp/` for the
next start to remove, and the job one or two.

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
The routes and the token of the new file hold for every request that comes
from then on. A request in progress and a fetch that runs end by the route
that they began with, and a request that joins such a fetch gets its
response. An address that the new file names too keeps what is known of
it: that it is down, the tries to reach it and the connections that are
kept (§7). One that it names no more is forgotten when the requests of
before have ended, and a new one counts as up. An object stays as it was
stored, and gets the `eviction_order` of its route with the next request
for it (§8). A file that a start would refuse, or one that has another
`listen` or `[cache]`, changes nothing: forebay logs why and goes on as it
was. It logs that it took a file over, too.

`forebay --check` reads the configuration and the token as a start does,
opens nothing, and says by its exit status whether forebay can use them.
A unit runs it before it sends the signal, so that a file that forebay
refuses fails where the change was asked for. The check knows neither the
forebay that runs nor whether systemd hands over a socket. So a file with
another `listen` or `[cache]` passes it, and only the log says that it was
refused. One whose `listen` does not go with the socket passes it too, and
the next start refuses it.

## 11. Tests

- `policy` is tested by tables: a request and a response in, a decision
  out.
- `store` is tested in a temporary directory: write, follow, replace,
  remove, start again, and files that are cut short or damaged.
- The job of `forms` is tested with an object in and a file with both forms
  out, with a new response and a purge that come while it runs and win, and
  with a 304 that comes then and costs it nothing.
- forebay as a whole is tested in one process against an origin that the
  test scripts, with a clock that the test moves. The cases are the lines of
  this document: one request to the origin for many clients, a stale
  object while the origin is down a month later, a hit after a restart
  with the right `Age`.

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
8. **What goes first.** An order of eviction by route.
9. **Forms.** The body of an object in more than one content coding in its
   one file, and the Brotli form that forebay makes of what is worth
   compressing.

After the third the prototype is tried in front of a real origin and
measured against an established cache. The fourth is what that trial asks
for first. The fifth is what a client needs that seeks in audio or video,
or takes up a download where it broke off. The sixth is what files take
that servers of others hold: such a server gives no lifetime, and is known
by a name of its own. The seventh is for a front proxy that has no other
server to go to while forebay is away: every client of it meets a restart.
The eighth is for a cache that large files share with small ones that
matter more. The ninth is for origins that send their files uncompressed,
where the front proxy otherwise compresses each response anew and at its
fastest level.

## 13. Later

Ideas, in no order. None is designed, and any may change or be dropped.
Each says where it would meet the code that the prototype has.

- **The addresses of an upstream otherwise.** Probes with a path and a
  status, which find an address that answers with errors before a request
  does; the addresses in turn, or by weight; a pass with a body that goes
  on to the next address when nothing of it was written; a `Host` that is
  written out for each address. `fetch` asks an upstream for an address,
  and all of this is behind that call.
- **The upstream otherwise**: TLS, a `Host` of its own, the time to open
  a connection as a setting, more tries of a fetch.
- **Codings from the upstream.** A fetch asks for Brotli and gzip, whoever
  the client is. A response that comes with one of them is stored as it
  came, as the first form of its object, and the job makes the identity
  form from it, and Brotli from gzip. A request that accepts no form that
  is there is passed. The format has the codings and the places for it.
- **Variants.** A response whose `Vary` names request headers other than
  `Accept-Encoding` is stored as a variant: an object for the key and the
  values of those headers, with a file of its own; a bound on the variants
  of a key; a fetch for each; a purge that takes them all. The meta has the
  place for the names and the values, and `index` would know the names for
  each key.
- **More of forms.** Zstandard and gzip forms; the types, the bounds and
  the quality as settings; a route whose objects forebay does not compress.
  `policy` decides all of it but the quality, and `forms` makes the forms.
- **Settings of a route** that change a decision of `policy`: a key
  without the query, or without some of its parameters; a floor, a cap or
  a fixed value for each of the four times, also against what the origin
  says; a lifetime for a status other than 200; headers to drop; a page
  for an error; the largest object to store.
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
- **The store**: a journal of the index, so that a start reads no
  directory, or a start that listens at once and reads the directory
  behind; a 304 that copies no body, with the head apart from it; the
  heads and the small bodies of what is used most in memory; reads that
  take no thread when the page is in memory; a floor of free space;
  another order of eviction, such as SIEVE; parts of an object stored
  without the whole.
- **HTTP**: more statuses; several ranges in one request; a `Range` with
  an `If-Match` or an `If-Unmodified-Since` answered from an object that
  has that very validator; an object made stale by a POST to its URL;
  memory of a key whose response is not stored, so that its requests do
  not wait for one another; `CDN-Cache-Control`; WebSocket; HTTP/2 from
  the front proxy; the PROXY protocol.
- **Operation**: metrics; a `size` of the cache that changes without a
  restart.
- **The rules of the front proxy.** The front proxy keeps TLS, HTTP/2 and
  HTTP/3, and what is not HTTP, and sends every HTTP request to forebay as
  its one backend. What it decided moves here: which upstream takes a host
  and a path, redirects, fixed responses, changed paths and headers. A
  route matches in more ways, by an exact path, a pattern or several
  hosts, and may do something other than send to an upstream. A route may
  turn the cache off, and every request of it is then a pass. These are
  more kinds of route and more decisions at the request, and `fetch` and
  the store do not change. It asks for other ideas of this list first:
  WebSocket, probes of the addresses, a start that listens at once and
  metrics by route. Every site then waits on forebay, where a cache alone
  can be gone around when it fails, so a host moves when what it needs is
  there, one at a time.
- **In place of the front proxy.** A listener with TLS, certificates read
  from files and read again on a signal, and HTTP/2. Limits on what a slow
  or hostile client may hold. TCP passed through for what is not HTTP.
  HTTP/3 last. The request and what is known of its connection reach
  `handler` as they do today.
