# Contributing

The plugin covers planning, coordination, execution through the host agent and experiment logging. Keep changes scoped to this repository.

## Local checks

Use Node.js 22. From the plugin root:

```sh
npm ci --ignore-scripts
npm test
npm run results
```

The offline tests exercise vote resolution, message reassembly, election logging and the reported study totals. They do not start Minecraft or contact a model provider.

## Changes and bug reports

- Describe the mode, plugin commit, host version and smallest task that reproduces the issue. Redact credentials, private chat and server addresses.
- For a behavior change, explain which modes it affects and add a focused test. Check both leader and follower behavior when changing a protocol message.
- Keep the historical study data stable. Document any necessary correction and its effect on reported results.
- If you ran a live task, include the observed world outcome and the logged completion flag separately.
