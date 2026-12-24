# Harbor IM AI Collaboration Guide

1. Before editing, check `git status --short` and inspect the diffs for the affected files. Preserve existing user changes and limit edits and formatting to the files in scope.
2. Use the [contribution guide](CONTRIBUTING.md) to choose formatting and verification commands. Read [business and data semantics](docs/semantics.md) before changing message sending, event sync, conversation permissions, or delivery. Read the [WebSocket protocol](docs/websocket.md) before changing frames and the [Kafka and gRPC guide](docs/kafka-grpc.md) before changing those interfaces.
3. Verify changes using `.env.example` as a template, temporary credentials, and a dedicated test environment. Remove real credentials, private keys, user message contents, and other sensitive data before sharing context with AI or external tools.
4. Before handing off, review the diff for scope and check that comments and documentation match the implementation. Report which checks ran, their results, and any checks that remain unverified and why. Cite the recorded results for any benchmark figures.
5. Commit or push only within the user's authorization. When the user requests a review first, finish the local edits and verification, list the proposed files, and wait for approval before committing or pushing.
