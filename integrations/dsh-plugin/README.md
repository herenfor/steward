# dsh-plugin-steward

Zero-coupling declarative bundle plugin wiring Steward's 4-tool stdio MCP bridge (`steward mcp-serve`) into DeepSeek Harness (`dsh`).

Install automatically via Steward:

```sh
steward connect --harness dsh
```

Or install manually into a named DSH profile when `steward` is on `PATH`:

```sh
dsh plugin --profile desktop add /path/to/dsh-plugin-steward
```
