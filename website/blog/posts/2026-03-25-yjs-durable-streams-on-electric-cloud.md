---
title: 'Yjs CRDTs over HTTP on Durable Streams'
description: >-
  y-durable-streams is a new open-protocol Yjs provider with built-in compaction, presence, and CDN caching built on Durable Streams.
excerpt: >-
  Sync Yjs documents over plain HTTP. y-durable-streams brings built-in compaction, real-time presence, and fan-out via CDN to collaborative apps and agentic systems.
authors: [balegas]
image: /img/blog/yjs-durable-streams-on-electric-cloud/header.png
tags: [durable-streams, cloud, release, sync, collaboration]
outline: [2, 3]
post: true
published: true
---

[Yjs](https://yjs.dev) is the de facto library for collaborative editing on the web. It's battle-proven, CRDT-based, and powers tools like [TipTap](https://tiptap.dev), [CodeMirror](https://codemirror.net), [BlockNote](https://www.blocknotejs.org/) and more. And it's not just collaboration between humans anymore — agents are increasingly editing documents, generating code, and filling in forms alongside users. Whether it's humans or agents collaborating, they need reliable, conflict-free&nbsp;sync.

>[!info] 🚀&nbsp; Try it now
>Sign up to [Electric&nbsp;Cloud](https://dashboard.electric-sql.com), create a&nbsp;Yjs service, and connect your app.
>See the [`y-durable-streams` source](https://github.com/durable-streams/durable-streams/tree/main/packages/y-durable-streams) and [demo&nbsp;app](https://github.com/durable-streams/durable-streams/tree/main/examples/yjs-demo) on&nbsp;GitHub.

## The problem with WebSockets

Most Yjs setups are built on WebSockets to relay updates to clients. WebSockets are point-to-point connections with no fan-out distribution. They require sticky connections and content can't be cached at a CDN, which means there is a latency penalty for every user or agent that needs to retrieve the initial state of a document.

There is no standardized reference implementation if you want to implement this yourself. There are hosted services you can buy, but that means vendor lock-in and a new piece of infrastructure to add to your&nbsp;stack.

## Yjs on bare HTTP

We've built [`y-durable-streams`](https://github.com/durable-streams/durable-streams/tree/main/packages/y-durable-streams) — a new Yjs provider on [Durable&nbsp;Streams](/primitives/durable-streams), an open HTTP protocol for persistent, resumable, real-time streams.

Instead of WebSocket relay servers, document updates flow through plain HTTP. Clients POST edits and subscribe for real-time updates via SSE or long-polling — no persistent connections, no sticky sessions. Because it's standard HTTP, it works with the infrastructure you already have: load balancers, reverse proxies, CDNs. Snapshots are cacheable at the edge, so fan-out scales without extra&nbsp;effort.

The provider handles document sync, server-side compaction, and awareness out of the box. It's open source, backed by an [open protocol specification](https://github.com/durable-streams/durable-streams/blob/main/packages/y-durable-streams/YJS-PROTOCOL.md), and now live on [Electric&nbsp;Cloud](/cloud).

## How it works

Each document is backed by a durable stream — a persistent, append-only log. Every edit is appended to the stream, and all connected clients receive it in real time. When a new client joins, it doesn't replay the full history. Instead, it loads a **snapshot** — a compacted version of the document at a point in time — and subscribes for live updates from there. As documents grow, the server automatically compacts accumulated updates into new snapshots, so initial sync stays&nbsp;fast.

Presence — cursors, selections, user info — is handled through **awareness streams**. These are ephemeral: clients only receive the latest changes, and each stream has a built-in TTL that garbage-collects stale state from disconnected clients. A default awareness stream is created with every document, and you can create additional named ones for different&nbsp;purposes.

For the full details, see the [Yjs Durable Streams Protocol](https://github.com/durable-streams/durable-streams/blob/main/packages/y-durable-streams/YJS-PROTOCOL.md)&nbsp;specification.

## Demo

A demo of `y-durable-streams` live on Electric&nbsp;Cloud. Game state is stored in a Yjs Y.Map — each grid cell is a CRDT entry with last-writer-wins conflict resolution. Player presence uses awareness streams. Open it in multiple tabs, share the room link, or try it on your&nbsp;phone.

<iframe src="/demos/territory-wars/index.html" style="width:100%;height:500px;border:none" sandbox="allow-same-origin allow-scripts allow-popups" allow="clipboard-write"></iframe>

## Get started

Here's how to set up a collaborative text editor. Create a Yjs document with awareness and point it at your&nbsp;endpoint:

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

The Yjs Durable Streams protocol is [fully documented](https://github.com/durable-streams/durable-streams/blob/main/packages/y-durable-streams/YJS-PROTOCOL.md) with a conformance test suite — you can self-host, switch providers, or build your own compatible server at any&nbsp;time.

Electric Cloud implements the documented protocol strictly — no proprietary extensions, no vendor-specific APIs. It's just a faster way to get&nbsp;started.

## Next steps

- sign up to [Electric Cloud](https://dashboard.electric-sql.com)
- check the [example app](https://github.com/durable-streams/durable-streams/tree/main/examples/yjs-demo)
- any questions, let us know in [Discord](https://discord.electric-sql.com)
