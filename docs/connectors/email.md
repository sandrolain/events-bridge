# email connector

`email` sends the payload as the body of one email over SMTP, using [go-mail](https://github.com/wneessen/go-mail). It is a runner only. It does not change payload or metadata.

## Example

Render an HTML body with the `template` runner, then send it:

```yaml
source:
  type: http
  options: {address: "127.0.0.1:8080", path: /orders, method: POST}
runners:
  - type: template
    options:
      template: '<p>Order {{ data.id }} received.</p>'
      autoescape: true
  - type: email
    options:
      host: smtp.example.com
      username: bridge@example.com
      password: env:SMTP_PASSWORD
      from: bridge@example.com
      to: [ops@example.com]
      subject: New order
      contentType: text/html
```

## Runner options

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `host` | string | — | yes | SMTP server host. |
| `port` | int | by `tlsMode` | no | 587 for `starttls`, 465 for `tls`, 25 for `none`. |
| `tlsMode` | string | `starttls` | no | `starttls` (mandatory upgrade), `tls` (implicit TLS) or `none`. |
| `tls` | object | disabled | no | [TLS block](../configuration.md#tls-block) with custom settings; applies when `tls.enabled` is true. It does not turn TLS on or off. |
| `username`, `password` | string | empty | together | SMTP authentication. `password` is a [secret](../configuration.md#secrets). Not allowed with `tlsMode: none`. |
| `from` | string | — | yes | Sender address. |
| `to`, `cc`, `bcc` | list | empty | at least one recipient source | Fixed recipients. |
| `subject` | string | empty | no | Fixed subject. |
| `subjectFromMetadataKey` | string | empty | no | Metadata key that overrides `subject` when it has a value. |
| `toFromMetadataKey` | string | empty | no | Metadata key with a comma-separated list that replaces `to` when it has a value. |
| `allowedRecipients` | list | empty | with `toFromMetadataKey` | Addresses or `@domain` entries accepted from metadata. A domain entry does not include subdomains. |
| `contentType` | string | `text/plain` | no | `text/plain` or `text/html`. |
| `attachments` | list | empty | no | Event workspace paths to attach, bounded by the workspace read limit. |
| `timeout` | duration | `15s` | no | Limit for connecting and for each server exchange. |

## Behavior and errors

Every event opens its own connection. SMTP 5xx replies, rejected metadata values and a message without recipients are permanent errors; other failures can be retried. If any recipient is refused, nothing is sent. Cancellation stops the connection attempt, but an exchange already in progress ends only at `timeout`.

Delivery can repeat: a lost reply after the server accepted the message, or a redelivery of the event, sends it again.

## Security

`allowedRecipients` applies to recipients taken from metadata, not to the configured ones. Metadata addresses containing `%` or `!`, a quoted `@` or non-ASCII characters are refused, as are control characters in a subject from metadata. With `contentType: text/html`, escape event data in the template (`autoescape: true`).

SPF, DKIM and DMARC are the responsibility of the sending domain and relay.
