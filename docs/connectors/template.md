# template connector

`template` renders a Pongo2 template using event data and metadata, writing the rendered text to payload or a metadata entry. It is a runner (`NewRunner`); it is not a source, service, or build source.

## Minimal configuration

```yaml
runners:
  - type: template
    options:
      template: 'Order {{ data.id }}: {{ data.total }}'
      inputFormat: json
```

## Runner options

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `template` | string | — | one of template/path | Inline Pongo2 template source. |
| `path` | string | — | one of template/path | Template file path; mutually exclusive with `template`. |
| `inputFormat` | string | `json` | no | Decode payload as `json` or pass it as `text`. |
| `metadataKey` | string | empty | no | Store rendered text at this metadata key instead of replacing payload. |
| `autoescape` | bool | false | no | Enable Pongo2 autoescaping. |
| `maxSteps` | int | `100000` | no | Maximum template execution steps; positive. |
| `maxOutputBytes` | int | `1048576` | no | Maximum rendered output bytes; positive. |
| `maxValueBytes` | int | `65536` | no | Maximum value bytes; positive. |

## Behavior

Templates receive `data` and `metadata`. JSON mode parses exactly one JSON value, retaining numeric values for template comparisons where representable. Text mode supplies the raw payload as a string. Rendered text replaces the payload unless `metadataKey` is set, in which case it is added to metadata and payload is preserved. Existing metadata entries are available except credential metadata keys and the `set-cookie` and `x-api-key` keys.

Invalid JSON and trailing data are permanent errors. Rendering errors are returned. The template is loaded and compiled at startup; execution limits apply during rendering. Cancellation is checked before and after the synchronous render. No ACK/NAK/reply operations are performed by this runner.

## Security

Template method calls are disabled. Step, output, and value limits apply. Template files are read through a rooted filesystem; each file is limited to 1 MiB. Credential-marked metadata and `set-cookie`/`x-api-key` are withheld from template context.

## Limits and output format

- With `path`, `include`, `extends` and `import` load from the template's directory and its subdirectories. Inline templates cannot load files. `ssi` is not allowed.
- Booleans render as `True` and `False`, and decimals with six digits (use `floatformat`). Integers outside the 64-bit range are strings. Objects do not render as plain JSON; compose the fields.
- A credential header name configured only on a runner, such as the `jwt` runner, is not known to the template runner and stays visible.
- The limits do not bound the size of the incoming payload, and a render is not interrupted by cancellation. Templates are meant to be written by the operator; these rules are not a sandbox for untrusted authors.
