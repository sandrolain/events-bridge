<?php

// PHP test runner for the cli runner protocol.
// The runner writes one EVBF message frame to standard input and reads the reply from file descriptor 3.
// Frame layout: magic "EVBF", 4-byte big-endian envelope length, binary envelope, body.
// Envelope layout: version byte, type byte (3 = message), event ID, metadata map, method, path,
// query, headers, request ID, status and body length. Every variable field is a uvarint length
// followed by its bytes; maps are a uvarint count followed by key and value pairs.

const EVBF_MAGIC = 'EVBF';
const EVBF_VERSION = 2;
const EVBF_TYPE_MESSAGE = 3;

function fail(string $message): void {
  fwrite(STDERR, "$message\n");
  exit(1);
}

function readUvarint(string $buffer, int &$pos): int {
  $value = 0;
  $shift = 0;
  while (true) {
    if ($pos >= strlen($buffer)) {
      fail('truncated envelope integer');
    }
    $byte = ord($buffer[$pos++]);
    $value |= ($byte & 0x7f) << $shift;
    if (($byte & 0x80) === 0) {
      return $value;
    }
    $shift += 7;
  }
}

function writeUvarint(int $value): string {
  $out = '';
  while ($value >= 0x80) {
    $out .= chr(($value & 0x7f) | 0x80);
    $value >>= 7;
  }
  return $out . chr($value);
}

function readBytes(string $buffer, int &$pos): string {
  $length = readUvarint($buffer, $pos);
  if ($length > strlen($buffer) - $pos) {
    fail('envelope field exceeds its input');
  }
  $value = substr($buffer, $pos, $length);
  $pos += $length;
  return $value;
}

function writeBytes(string $value): string {
  return writeUvarint(strlen($value)) . $value;
}

function readMetadata(string $buffer, int &$pos): array {
  $count = readUvarint($buffer, $pos);
  $metadata = [];
  for ($i = 0; $i < $count; $i++) {
    $key = readBytes($buffer, $pos);
    $metadata[$key] = readBytes($buffer, $pos);
  }
  return $metadata;
}

function writeMetadata(array $metadata): string {
  $out = writeUvarint(count($metadata));
  foreach ($metadata as $key => $value) {
    $out .= writeBytes((string) $key) . writeBytes((string) $value);
  }
  return $out;
}

function readFrame(string $input): array {
  if (strlen($input) < 8 || substr($input, 0, 4) !== EVBF_MAGIC) {
    fail('input is not an EVBF frame');
  }
  $envelopeLength = unpack('N', substr($input, 4, 4))[1];
  if ($envelopeLength > strlen($input) - 8) {
    fail('envelope length exceeds the input');
  }
  $envelope = substr($input, 8, $envelopeLength);
  $body = substr($input, 8 + $envelopeLength);

  if (strlen($envelope) < 2 || ord($envelope[1]) !== EVBF_TYPE_MESSAGE) {
    fail('input frame is not a message');
  }
  $pos = 2;
  readBytes($envelope, $pos); // event ID, not needed by the test
  $metadata = readMetadata($envelope, $pos);
  return [$metadata, $body];
}

function writeFrame(array $metadata, string $body): string {
  $envelope = chr(EVBF_VERSION) . chr(EVBF_TYPE_MESSAGE)
    . writeBytes('')                 // event ID
    . writeMetadata($metadata)
    . writeBytes('')                 // method
    . writeBytes('')                 // path
    . writeUvarint(0)                // query
    . writeUvarint(0)                // headers
    . writeBytes('')                 // request ID
    . writeUvarint(0)                // status
    . writeUvarint(strlen($body));   // body length
  return EVBF_MAGIC . pack('N', strlen($envelope)) . $envelope . $body;
}

[$metadata, $body] = readFrame(file_get_contents('php://stdin'));

$data = json_decode($body, true);
if (json_last_error() !== JSON_ERROR_NONE || !is_array($data)) {
  fail('Invalid JSON input.');
}

$data['php_runner'] = 'Processed by PHP runner';

$response = writeFrame($metadata, json_encode($data));

$out = fopen('php://fd/3', 'wb');
if ($out === false) {
  fail('file descriptor 3 is not available');
}
fwrite($out, $response);
fclose($out);
exit(0);
