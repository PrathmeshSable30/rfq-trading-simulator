# BlazingMQ broker config

The files in `config/` are BlazingMQ's single-node example configuration, copied unchanged from
[bloomberg/blazingmq](https://github.com/bloomberg/blazingmq) at release `v0.95.28`
(`docker/single-node/config`). They are © Bloomberg Finance L.P., licensed under the
Apache License 2.0.

They define one local broker listening on port 30114, and these test domains:

| Domain | Storage | Routing |
|---|---|---|
| `bmq.test.mem.priority` | in memory | each message to one consumer |
| `bmq.test.persistent.priority` | on disk | each message to one consumer |
| `bmq.test.mem.fanout`, `bmq.test.persistent.fanout` | memory / disk | each message to every app |
| `bmq.test.mem.broadcast` | in memory | to all connected consumers, no storage |

Each queue holds at most 1,000 messages or 1 MB, and each domain 2,000 messages or 2 MB in
total. See docs/blazingmq.md for what that means for this project.
