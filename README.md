# forebay

forebay is a caching reverse proxy. It stands between a front proxy, which
terminates TLS, and the origins. It stores responses on disk as the
origin's headers allow, serves them from there, and keeps them across a
restart.

It is a prototype, and so far there is only its design:
[doc/design.md](doc/design.md), with the milestones. Nothing of it is
ready for use.

## License

MIT, see [LICENSE](LICENSE).
