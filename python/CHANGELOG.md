# Changelog

## 0.1.1

Without a callback, the Workflow now sees an answer within about 30 seconds during the first 15 minutes. Before, the gap between checks doubled from the start, so an answer after five minutes could wait five more. Running Workflows continue without a reset and follow the new timing from their next check. A question that waits longer than 15 minutes makes about 25 more checks than before.

## 0.1.0

First release: `PusharyPlugin` for the Worker, `ask_human` for Workflows, `deliver_callback` for an instant resume, and `connect` for a user's phone.
