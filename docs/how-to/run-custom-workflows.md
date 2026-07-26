# Run custom ComfyUI workflows

A custom workflow lets a requester send their own ComfyUI graph instead of picking one of the
workflows the worker ships. This is **off by default**, because the graph is written by
whoever submitted the request rather than by you.

## Turning it on

```yaml
# bridgeData.yaml
allow_custom_workflow: true
```

The worker advertises the flag when it pops jobs, so the horde only offers custom-workflow
requests to workers which have opted in. Everything else is unaffected: a worker with the flag
off keeps receiving ordinary jobs and simply never sees these.

## What a custom workflow may contain

The graph is vetted before anything runs, in `hordelib.pipeline.user_graph`:

- **Only nodes that ship with ComfyUI.** No custom nodes at all - not even the third-party
  nodes hordelib vendors for its own pipelines. The allowlist is derived from ComfyUI's own
  builtin/custom boundary rather than hand-maintained, so a ComfyUI upgrade cannot quietly
  widen it.
- **No file access.** Every node class that takes a filename, path or model name is rejected,
  as is any input value that looks like a path or URL. Models and source images are supplied
  by the horde through its own loader nodes.
- **No remote calls.** ComfyUI's API nodes (`comfy_api_nodes.*`) are refused as a category;
  they would spend your credentials.
- **No unbounded work.** Node count, total sampling steps, resolution, batch size and the
  number of samplers are all capped.

The horde still chooses the model and supplies the prompt and seed, injecting them into nodes
identified by their titles (`model_loader`, `prompt`, `sampler`, `output_image`, and so on).
A graph is rejected with a specific reason if it is missing the ones the horde must write to.

## Turning it off again

Set `allow_custom_workflow: false` and restart, or set `HORDELIB_ALLOW_CUSTOM_WORKFLOWS=0` in
the environment - that variable can only ever disable the feature, never enable it, so it is
a safe kill switch to leave in place.

## Live progress

While a custom workflow runs, the worker reports which node is executing to the horde, which
streams it to the requester. This is best-effort: it shares the worker's existing HTTP session,
is rate-limited to a few events a second per job, and is discarded rather than retried if the
horde is unreachable. It can never slow down or fail a generation.
