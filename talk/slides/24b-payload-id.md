---
layout: left
title: Payload is an id
---
# The payload is an id
`Insert { at: Anchor, payload: Id }`: for text the payload is `value_id('h')`, the hash of a canonical encoding of the character.
Any content-addressed value fits the same slot: an integer, a blob hash, or the origin id of another object.
The sequence never interprets the payload. Rendering does.
