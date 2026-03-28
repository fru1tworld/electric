---
title: '...'
description: >-
  ...
excerpt: >-
  ...
authors: [balegas]
image: /img/blog/yjs-durable-streams-on-electric-cloud/header.jpg
tags: [durable-streams, cloud, release, sync, collaboration]
outline: [2, 3]
post: true
published: false
---

<!-- STRUCTURAL NOTE: This is a release post. Lead with what shipped and why
     it matters. Factual, brisk, no preamble. Let the content do the work. -->

Yjs durable streams are now available on Electric Cloud. Real-time
collaborative editing as a managed service — sync Yjs documents over HTTP
instead of WebSockets.

Open protocol. Sub-50ms latency. Runs on the edge. Built-in compaction. No
infrastructure to manage. Create a service, point your Yjs app at it.

<!-- TONE: Compressed, confident. This paragraph IS the pitch.
     Expand each line slightly into prose but keep it tight. -->

:::info
- [Create a Yjs service on Electric Cloud](https://github.com/durable-streams/durable-streams/tree/main/examples/yjs-demo)
- [`y-durable-streams` on GitHub](https://github.com/durable-streams/durable-streams/tree/main/packages/y-durable-streams)
- [Demo app](https://github.com/durable-streams/durable-streams/tree/main/examples/yjs-demo)
:::

## Context

<!-- STRUCTURAL NOTE: Brief orientation only. 2-3 bullets. Not a backstory —
     just enough for readers who haven't been following durable streams. -->

- Durable Streams is an open HTTP protocol for persistent, resumable,
  real-time streams. Append-only logs with their own URL that clients can
  read from any position
- `y-durable-streams` is a Yjs provider that replaces WebSocket-based sync
  with plain HTTP — works with standard load balancers and CDNs, no sticky
  sessions
- Electric Cloud has been running durable streams services since January.
  Yjs is the latest service type

## What's shipping

<!-- STRUCTURAL NOTE: Concrete capabilities. Lead with benefits,
     follow with specifics. Each bullet = something the reader can now do. -->

- Managed Yjs sync on Electric Cloud — one click to create a service, get
  an endpoint, connect your Yjs app
- Sub-50ms latency, edge-deployed, scales without you thinking about it
- Built-in server-side compaction — accumulated updates get merged into
  snapshots automatically, initial loads stay fast as documents grow
- Awareness and presence out of the box — cursors, selections, user status
  over the same HTTP transport
- Open protocol, no vendor lock-in — `y-durable-streams` works against any
  durable streams server, self-hosted or cloud
- Just HTTP — no WebSocket servers, no sticky sessions, CDN-friendly

<!-- ASSET: demo video or GIF of collaborative editor with multiple cursors
     and presence indicators -->

## Get started

<!-- STRUCTURAL NOTE: Show don't tell. The reader should be able to try it
     from this section. One-click setup — keep it minimal. -->

<!-- AUTHOR NOTE: Include the direct link to create a Yjs service on Cloud.
     This is a single click — don't over-explain the process. -->

- Link to create a Yjs durable streams service on Electric Cloud
- Clone the demo app and point it at your cloud endpoint:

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

<!-- AUTHOR NOTE: Confirm the exact baseUrl pattern for cloud endpoints.
     Mention it works with any Yjs editor binding — CodeMirror, ProseMirror,
     TipTap, BlockNote, etc. -->

***

Next steps:

- [Sign up for Electric Cloud](https://dashboard.electric-sql.cloud/)
- [Try the demo](https://github.com/durable-streams/durable-streams/tree/main/examples/yjs-demo)
- [Join Discord](https://discord.electric-sql.com)

***

<!-- DELETE EVERYTHING BELOW THIS LINE BEFORE PUBLISHING -->

<!-- ## Meta

### Intent

- **What:** Yjs durable streams now available as a managed service on Electric Cloud
- **Hook:** Open protocol, sub-50ms latency, runs on the edge, built-in compaction, just HTTP — no WebSocket infrastructure
- **Takeaway:** Works with your existing stack, no vendor lock-in, cheap to run and scale
- **CTAs:** Sign up for Cloud, try the demo
- **Authority:** Electric team, experts in sync, background in CRDTs

### Title brief

Direction: Something direct and specific. "Yjs durable streams on Electric Cloud"
or "Real-time collaboration with Yjs on Electric Cloud". Sentence case, not Title
Case. Keep it short.

### Description brief

For SEO. Convey: managed Yjs sync service on Electric Cloud, HTTP-based (not
WebSocket), sub-50ms latency, open protocol, no vendor lock-in. Target developers
searching for Yjs hosting, Yjs sync, collaborative editing infrastructure.

### Excerpt brief

For the blog listing card. Max 3 short sentences. What shipped (Yjs durable
streams on Cloud), why it's interesting (HTTP, fast, open protocol), try it now.
Match word length of existing post excerpts.

### Image prompt

Abstract visualization of collaborative editing — multiple cursors or document
nodes connected over a network. Dark theme background. Electric brand colors:
purple (#D0BCFF), green (#00d2a0), cyan (#75fbfd). Center-center composition.
16:9 aspect ratio, ~1536x950px. High-quality JPG. Use /blog-image-brief for
a detailed prompt with reference analysis.

### Asset checklist

- [ ] Demo video or GIF: collaborative editor with multiple cursors and presence
- [ ] Code snippet: confirm exact cloud baseUrl pattern for YjsProvider
- [ ] Info box links: cloud dashboard URL, create-service link, demo repo link

### Typesetting checklist

- [ ] Use non-breaking spaces where appropriate to avoid widows and orphans
- [ ] Title uses sentence case, not Title Case
- [ ] Check title, image, and general post at different screen widths
- [ ] No LLM tells: "it's worth noting", "importantly", "in conclusion",
      "let's dive in", "at its core", "in today's landscape"

### Open questions

- Exact URL pattern for cloud Yjs service endpoints
- Performance numbers beyond sub-50ms to include?
- Specific "coming next" items if any are decided later

-->
