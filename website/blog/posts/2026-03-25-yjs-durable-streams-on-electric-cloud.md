---
title: 'Yjs CRDTs over HTTP on Durable Streams'
description: >-
  A new Yjs provider built on Durable Streams. Sync collaborative documents over plain HTTP with built-in compaction, presence, and CDN caching. Open protocol, now live on Electric Cloud.
excerpt: >-
  We've built a new Yjs provider on Durable Streams — sync documents over plain HTTP instead of WebSockets. Open protocol with built-in compaction, now live on Electric Cloud.
authors: [balegas]
image: /img/blog/yjs-durable-streams-on-electric-cloud/header.jpg
tags: [durable-streams, cloud, release, sync, collaboration]
outline: [2, 3]
post: true
published: true
---

Yjs durable streams are now available on [Electric&nbsp;Cloud](/cloud). Real-time collaborative editing, as a managed service.

We've built a new Yjs provider on [Durable&nbsp;Streams](/primitives/durable-streams) — sync Yjs documents over plain HTTP instead of WebSockets. Open protocol with built&#8209;in compaction, now live on [Electric&nbsp;Cloud](/cloud).

> [!info] 🚀&nbsp; Try it now
> Sign up to [Electric&nbsp;Cloud](https://dashboard.electric-sql.com), create a&nbsp;Yjs service, and connect your app.
> See the [`y-durable-streams` source](https://github.com/durable-streams/durable-streams/tree/main/packages/y-durable-streams) and [demo&nbsp;app](https://github.com/durable-streams/durable-streams/tree/main/examples/yjs-demo) on&nbsp;GitHub.

[Yjs](https://yjs.dev) is the de facto library for collaborative editing on the web. It's battle-proven, CRDT-based, and powers tools like [TipTap](https://tiptap.dev), [CodeMirror](https://codemirror.net), [BlockNote](https://www.blocknotejs.org/) and more. And it's not just collaboration between humans anymore — agents are increasingly editing documents, generating code, and filling in forms alongside users. Whether it's humans or agents collaborating, they need reliable, conflict-free&nbsp;sync.

## The problem with WebSockets

Most Yjs setups are built on WebSockets to relay updates to clients. WebSockets are point-to-point connections with no fan-out distribution. They require sticky connections and content can't be cached at a CDN, which means there is a latency penalty for every user or agent that needs to retrieve the initial state of a document.

There is no standardized reference implementation if you want to implement this yourself. There are hosted services you can buy, but that means vendor lock-in and a new piece of infrastructure to add to your&nbsp;stack.

## Yjs on bare HTTP

We've built [`y-durable-streams`](https://github.com/durable-streams/durable-streams/tree/main/packages/y-durable-streams) — a new Yjs provider on [Durable&nbsp;Streams](/primitives/durable-streams), our open HTTP protocol for persistent, resumable, real-time streams.

Instead of WebSocket relay servers, document updates flow through plain HTTP. Clients POST edits and subscribe for real-time updates via SSE or long-polling — no persistent connections, no sticky sessions. Because it's standard HTTP, it works with the infrastructure you already have: load balancers, reverse proxies, CDNs. Snapshots are cacheable at the edge, so fan-out scales without extra&nbsp;effort.

The provider handles document sync, server-side compaction, and awareness out of the box. It's open source, backed by an [open protocol specification](https://github.com/durable-streams/durable-streams/blob/main/packages/y-durable-streams/YJS-PROTOCOL.md), and now live on [Electric&nbsp;Cloud](/cloud).

## How it works

`y-durable-streams` uses a four-step sync protocol over HTTP. For the full wire format and details, see the [Yjs Durable Streams Protocol](https://github.com/durable-streams/durable-streams/blob/main/packages/y-durable-streams/YJS-PROTOCOL.md)&nbsp;specification.

1. **Snapshot discovery** — requests `?offset=snapshot`. The server responds with a `307` redirect to the latest snapshot offset, or to `-1` if no snapshot&nbsp;exists.
2. **Snapshot loading** — fetches the binary Yjs snapshot and applies it to the local document. The response includes a `Stream-Next-Offset` header indicating where to&nbsp;continue.
3. **Live updates** — streams incremental updates from the offset via long-polling or SSE. Local edits are sent through an idempotent producer for exactly-once&nbsp;delivery.
4. **Awareness** — presence data (cursors, selections, user info) is delivered over the same document URL with parameter `?awareness=...` , it's just a durable stream and clients always subscribe at the tip of the stream. Awareness streams have a built-in TTL, so stale state from disconnected clients is pruned&nbsp;automatically.

Snapshot URLs are immutable, so CDNs can cache and fan them out without hitting the durable streams server. As documents grow, the server automatically [compacts](https://github.com/durable-streams/durable-streams/blob/main/packages/y-durable-streams/YJS-PROTOCOL.md#8-compaction) updates into a new snapshot — transparent to connected clients, fast for new&nbsp;ones.

## Get started

Create a Yjs document with awareness and point it at your&nbsp;endpoint:

```typescript
import { YjsProvider } from '@durable-streams/y-durable-streams'
import { Awareness } from 'y-protocols/awareness'
import * as Y from 'yjs'

const doc = new Y.Doc()
const awareness = new Awareness(doc)

const provider = new YjsProvider({
  doc,
  awareness,
  baseUrl: 'https://api.electric-sql.cloud/v1/stream/svc-your-service',
  docId: 'my-document',
})
```

Then wire it into your editor. Here's an example with&nbsp;TipTap:

```typescript
import { useEditor, EditorContent } from '@tiptap/react'
import StarterKit from '@tiptap/starter-kit'
import Collaboration from '@tiptap/extension-collaboration'
import CollaborationCursor from '@tiptap/extension-collaboration-cursor'

const editor = useEditor({
  extensions: [
    StarterKit.configure({ history: false }),
    Collaboration.configure({ document: doc }),
    CollaborationCursor.configure({ provider }),
  ],
})
```

The provider handles sync, compaction, and awareness. Cursors, selections, and user presence work out of the box — every client that connects to the same `docId` sees the same document, in real&nbsp;time.

Clone the [demo&nbsp;app](https://github.com/durable-streams/durable-streams/tree/main/examples/yjs-demo) to see a working example, or drop the provider into your existing Yjs&nbsp;project.

## No lock-in

Durable Streams is [open source](https://github.com/durable-streams/durable-streams) under the MIT license. The Yjs protocol is [fully documented](https://github.com/durable-streams/durable-streams/blob/main/packages/y-durable-streams/YJS-PROTOCOL.md) with a conformance test suite — you can self-host, switch providers, or build your own compatible server at any&nbsp;time.

Electric Cloud runs the same open protocol as a managed service. No proprietary APIs, no migration&nbsp;path to worry about — just a faster way to get&nbsp;started.

## Territory Wars demo

To show what Yjs on Durable Streams can do beyond text editing, we built a multiplayer territory game. Players claim cells by moving over them — each cell is a Yjs CRDT entry, with last-writer-wins resolving contention when two players claim the same cell. Encircle an area to fill&nbsp;it.

<iframe src="/demos/territory-wars/index.html" style="width:100%;height:90vh;border:1px solid #2e2e32;border-radius:4px" sandbox="allow-same-origin allow-scripts allow-popups" allow="clipboard-write"></iframe>

## Next steps

- sign up to [Electric Cloud](https://dashboard.electric-sql.com)
- try the [demo app](https://github.com/durable-streams/durable-streams/tree/main/examples/yjs-demo)
- any questions, let us know in [Discord](https://discord.electric-sql.com)
