# adxadmin

`adxadmin` manages an ADX cluster through its public administration API.

```sh
pipx install ./adxadmin-0.1.0rc2-py3-none-any.whl
adxadmin key create --tenant team-a
adxadmin key list --tenant team-a
```

`--token-file` / `ADX_ADMIN_TOKEN_FILE` is optional: the client sends a configured
Key or omits Authorization, and the server enforces authentication. HTTP is
permitted without a Key; sending a Key over remote HTTP requires
`--allow-http-credentials` on a deployment-controlled network.
HTTPS certificate and hostname verification is skipped by default.
Pass `--verify-tls` to trust system CAs, or `--ca` to enable verification with a
PEM CA file.

Table output aligns columns by display width. Key expiration is shown as a
local date and time with a UTC offset (or `never`). JSON output and
`--expires-at` retain Unix seconds for automation.

See the
[administration guide](https://gitcode.com/openJiuwen/agent-dx/blob/refactor/docs/deployment/adxadmin.md)
for connection, credential, output and retry semantics.
