---
"eve": patch
---

A Slack thread opened with `initialMessage` gets its root message once, and a parent agent takes a remote subagent's result once, when Workflow runs two copies of the step that sends them.

The root post now runs once across copies of the step attempt, and every copy opens the session on that one thread. The subagent callback route acknowledges a second result for a call it already took, without resuming the parent again.
