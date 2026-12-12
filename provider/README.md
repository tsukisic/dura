# Model registry

Load the personal configuration with `provider.LoadRegistry(provider.ModelConfigPath(home))`. Pass additional paths to overlay configuration in order. The CLI can pass a project's models file after resolving project trust.

```json
{
  "aliases": {"review": "local/qwen3:8b:high"},
  "providers": {
    "local": {
      "api": "openai-completions",
      "baseUrl": "http://127.0.0.1:11434/v1",
      "models": [
        {
          "id": "qwen3:8b",
          "name": "Example local model",
          "aliases": ["local-qwen"],
          "thinkingLevels": ["off", "high"],
          "thinkingLevelMap": {"high": "high"}
        }
      ]
    }
  }
}
```

Set `apiKeyEnv` to the name of an environment variable when an endpoint requires a key, or set `apiKey` to a literal or a reference such as `$MY_MODEL_KEY`. Provider defaults can be overridden on an individual model.

Use `endpoints` to name discoverable API roots and `defaultEndpoint` to select the default root. `provider.LoadDiscoveredRegistry` adds live model metadata to configured routes in memory. Pass a qualified selector such as `gateway/org/model` to address a model when discovery is unavailable. Set the endpoint's fallback `api` or declare model-specific protocol and limits under `providers` when offline execution requires them.

`List()` returns the full registered model catalog, while `Available()` omits unconfigured built-in routes whose credential environment variables are unset. `Resolve(selector)` accepts a qualified `provider/id`, a unique bare ID, or an alias, with an optional `:thinking` suffix. `ResolveAll(selectors)` preserves the caller's order. Each model exposes `Selector()`, `WithThinking(level)`, and `Config()`. The registry implements `agent.Provider`, so an existing session can switch provider or thinking level through its model selector.

`provider.Retry(registry, provider.RetryConfig{})` retries recoverable failures before the first emitted block. The default permits three attempts, uses exponential backoff starting at 250 ms, and caps a single wait at five seconds.
