# Changelog

## 0.1.2

A Worker that runs as CommonJS now fails at once when Pushary refuses a request, for example because of a wrong key. Before, it kept retrying for about ten minutes. It needs `@pushary/server` 2.30.1 or later.

## 0.1.1

No code change. From this version on, our release workflow publishes the package instead of a person.

## 0.1.0

First release: `PusharyPlugin` for the Worker, `askHuman` for Workflows, `createPusharyCallback` for an instant resume, and `connect` for a user's phone.
