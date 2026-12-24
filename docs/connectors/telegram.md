# telegram connector

`telegram` sends the payload to a chat through the [Telegram Bot API](https://core.telegram.org/bots/api), using [go-telegram/bot](https://github.com/go-telegram/bot). It is a runner only and does not receive updates. It does not change payload or metadata.

## Example

```yaml
source:
  type: http
  options: {address: "127.0.0.1:8080", path: /alerts, method: POST}
runners:
  - type: template
    options:
      template: 'Alert: {{ data.message }}'
  - type: telegram
    options:
      token: env:TELEGRAM_BOT_TOKEN
      chatId: "-1001234567890"
```

The bot must be a member of the group or channel, or the user must have started a conversation with it.

## Runner options

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `token` | string | — | yes | Bot token; a [secret](../configuration.md#secrets). |
| `chatId` | string | empty | this or `chatIdFromMetadataKey` | Chat ID or `@channelname`. |
| `chatIdFromMetadataKey` | string | empty | no | Metadata key that overrides `chatId` when it has a value. |
| `allowedChatIds` | list | empty | with `chatIdFromMetadataKey` | Chats accepted from metadata, compared exactly. |
| `parseMode` | string | empty | no | `HTML` or `MarkdownV2`; empty sends plain text. |
| `documentPath` | string | empty | no | Event workspace file sent as a document, with the payload as caption. |
| `apiUrl` | URL | `https://api.telegram.org` | no | Bot API server. HTTPS is required unless the host is loopback. |
| `timeout` | duration | `15s` | no | Request limit; positive. |

## Behavior and errors

Telegram accepts 4096 characters of text and 1024 of caption. Longer text is not split. With an empty `parseMode` the bridge checks the limit; otherwise Telegram does.

A disallowed chat, oversize or empty text, a chat migration and Telegram replies 400, 401, 403, 404 and 413, redirects, and a missing or oversize document are permanent errors. Other failures, including 429, can be retried. The runner does not read `retry_after` and does not limit its own rate; Telegram publishes [limits](https://core.telegram.org/bots/faq) per chat, group and bot.

Delivery can repeat: a lost response or a redelivery of the event sends the message again.

## Security

The token is part of the request URL: it is removed from error texts, which are cut at 500 characters, redirects are not followed, and `apiUrl` receives it, so point it only at a server you trust. With a `parseMode`, escape event data in the template.

`documentPath` follows symbolic links that stay inside the event workspace: if event content can create a link there, another workspace file can be sent.
