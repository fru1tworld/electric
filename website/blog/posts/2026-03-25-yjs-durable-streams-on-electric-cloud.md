---
title: 'Yjs collaboration on Electric Cloud'
description: >-
  Managed Yjs sync on Electric Cloud. Real-time collaborative editing over HTTP with sub-50ms latency, built-in compaction and presence. No WebSocket infrastructure to manage.
excerpt: >-
  Yjs durable streams are now available on Electric Cloud. Managed real-time collaboration over HTTP — with built-in compaction, presence, and no infrastructure to manage.
authors: [balegas]
image: /img/blog/yjs-durable-streams-on-electric-cloud/header.jpg
tags: [durable-streams, cloud, release, sync, collaboration]
outline: [2, 3]
post: true
published: false
---

Yjs durable streams are now available on [Electric&nbsp;Cloud](/cloud). Real-time collaborative editing, as a managed service.

Create a service, get an endpoint, point your Yjs app at it. Sub&#8209;50ms latency, edge&#8209;deployed, with built&#8209;in compaction and presence. No&nbsp;WebSocket servers to run. No&nbsp;infrastructure to&nbsp;manage.

> [!info] 🚀&nbsp; Try it now
> Sign up to [Electric&nbsp;Cloud](https://dashboard.electric-sql.com), create a&nbsp;Yjs service, and connect your app.
> See the [`y-durable-streams` source](https://github.com/durable-streams/durable-streams/tree/main/packages/y-durable-streams) and [demo&nbsp;app](https://github.com/durable-streams/durable-streams/tree/main/examples/yjs-demo) on&nbsp;GitHub.

## Every app needs collaboration

[Yjs](https://yjs.dev) is the standard library for building collaborative editing. It's a CRDT-based framework that handles conflict-free merging of concurrent edits, with bindings for every major editor: [ProseMirror](https://prosemirror.net), [TipTap](https://tiptap.dev), [CodeMirror](https://codemirror.net), [BlockNote](https://blocknoteeditor.org), [Lexical](https://lexical.dev) and more. If you're adding real-time collaboration to a web app today, you're almost certainly using Yjs.

The hard part isn't the client. Yjs gives you a great local editing experience. The hard part is the sync infrastructure behind it.

## The sync problem

Most Yjs setups require a WebSocket server to relay updates between clients. That means sticky sessions, custom load balancing, and infrastructure that doesn't play nicely with modern edge deployments or CDNs.

As documents grow, you also need a compaction strategy — without one, new clients joining a session have to replay the full edit history before they can render the document. That gets slow fast. And if you want presence (cursors, selections, who's online), that's another layer of state to manage and distribute.

You can build all of this yourself. Many teams do. But it's a meaningful amount of backend work that has nothing to do with your actual product.

## What we've built

Yjs durable streams on Electric Cloud handle this for you. One managed service that covers sync, compaction, and presence — all over standard HTTP.

**No WebSocket infrastructure.** Sync happens over [Durable&nbsp;Streams](/primitives/durable-streams), our open HTTP protocol for persistent, resumable, real-time streams. Plain HTTP means standard load balancers, CDN compatibility, and no sticky sessions. It works with the infrastructure you already&nbsp;have.

**Built-in compaction.** As a document accumulates edits, the server automatically merges them into snapshots. Clients joining an existing document get the compacted state, not the full history. Initial loads stay fast no matter how long the document has been&nbsp;edited.

**Presence out of the box.** Awareness — cursors, selections, user status — travels over the same HTTP transport. No separate channel to configure or&nbsp;manage.

**Edge-deployed, auto-scaling.** Your service runs on the edge with sub&#8209;50ms latency. It scales with your usage. You don't think about capacity&nbsp;planning.

**Open protocol, no lock-in.** The [`y-durable-streams`](https://github.com/durable-streams/durable-streams/tree/main/packages/y-durable-streams) provider works against any durable streams server — hosted on Electric Cloud or self-hosted. Switch whenever you&nbsp;want.

## How it works

Under the hood, each Yjs document is a [Durable&nbsp;Stream](https://durablestreams.com) — a persistent, append-only log with its own URL. Clients POST updates to the stream and GET them back, using standard HTTP long-polling or Server-Sent Events for real-time&nbsp;delivery.

This is a fundamentally different architecture from WebSocket-based Yjs sync. There's no persistent connection between client and server. Every interaction is a normal HTTP request, which means it works through load balancers, proxies, and CDNs without any special configuration. You can put a CDN in front of your sync endpoint the same way you would for any other&nbsp;API.

When a client connects for the first time, it doesn't need to replay the document's entire edit history. Snapshots are a first-class concept in the protocol. The server automatically [compacts](https://github.com/durable-streams/durable-streams/blob/main/packages/y-durable-streams/YJS-PROTOCOL.md#8-compaction) accumulated updates into a snapshot — a single representation of the current document state at a specific stream&nbsp;offset.

```
  Document stream (append-only log of Yjs updates)
  ┌─────┬─────┬─────┬─── ─ ─ ─── ─┬─────┬─────┬─────┬─────┬─────┬╌╌╌╌╌┐
  │  0  │  1  │  2  │     ...      │4780 │4781 │4782 │4783 │4784 │ ... │
  └─────┴─────┴─────┴─── ─ ─ ─── ─┴─────┴─────┴──┬──┴─────┴─────┴╌╌╌╌╌┘
                                                   │
                                        compacted  │
                                        into       ▼
  Client                             ┌──────────────────┐
  GET ?offset=snapshot ─── 307 ────▶ │     snapshot      │
                                     │  @offset 4782     │  ← immutable URL,
                                     │  next-offset:4783 │    cacheable
                                     └──────────────────┘
                                              │
               client applies snapshot,       │
               then subscribes from 4783      ▼
                                     GET ?offset=4783&live=sse
```

A new client requests `?offset=snapshot` — a sentinel value that redirects to the latest compacted snapshot at a stable, offset-addressed URL like `?offset=4782_snapshot`. The client loads the document state from there and subscribes for live updates starting from the next offset. Because each snapshot lives at an immutable URL, it's inherently cacheable — CDNs and HTTP caches can serve it directly without hitting your sync&nbsp;server.

Awareness — cursors, selections, online status — flows over the same URL path as document updates, just on a separate query parameter. One URL, one auth scope, one transport for everything. Awareness streams are ephemeral with a built-in TTL, so stale presence data from disconnected clients gets pruned&nbsp;automatically.

The full protocol is [open and documented](https://github.com/durable-streams/durable-streams/blob/main/packages/y-durable-streams/YJS-PROTOCOL.md), with a conformance test suite so anyone can implement a compatible&nbsp;server.

## Get started

Create a Yjs service on [Electric&nbsp;Cloud](https://dashboard.electric-sql.com) and connect your app:

```typescript
import { YjsProvider } from '@durable-streams/y-durable-streams'
import * as Y from 'yjs'

const doc = new Y.Doc()
const provider = new YjsProvider({
  doc,
  baseUrl: 'https://your-service.electric-sql.cloud/v1/yjs',
  docId: 'my-document',
})
```

That's it. The provider handles sync, compaction, and awareness. It works with any Yjs-compatible editor binding — ProseMirror, TipTap, CodeMirror, BlockNote, whatever you're&nbsp;using.

Clone the [demo&nbsp;app](https://github.com/durable-streams/durable-streams/tree/main/examples/yjs-demo) to see it in action, or drop the provider into your existing Yjs&nbsp;project.

## Next steps

- [Sign up for Electric Cloud](https://dashboard.electric-sql.com)
- [Try the demo](https://github.com/durable-streams/durable-streams/tree/main/examples/yjs-demo)
- [Join Discord](https://discord.electric-sql.com)
