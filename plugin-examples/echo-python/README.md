# Echo plugin (Python)

Any-language plugin example. No Node, no build step: the manifest
`command` is spawned directly and speaks newline-delimited JSON-RPC 2.0
over stdio (see `docs/plugins.md`).

Enable it in `$AGENTS_CORE_HOME/config.json`:

```json
{
  "version": 1,
  "pluginsEnabled": true,
  "plugins": {
    "echo-python": {
      "source": "directory",
      "path": "/absolute/path/to/plugin-examples/echo-python",
      "enabled": true,
      "permissions": ["workspace.read"]
    }
  }
}
```

Then `agents plugin ls` and
`agents plugin call echo-python echo '{"hello":"world"}'`.
