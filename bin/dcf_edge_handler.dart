import 'dart:convert';
import 'dart:io';

import 'package:shelf/shelf.dart';
import 'package:shelf/shelf_io.dart' as shelf_io;
import 'package:shelf_router/shelf_router.dart';

const int _maxPayloadBytes = 64 * 1024; // 64 KB hard limit for edge workloads
const int _maxProcessingMs = 5000;      // 5 s soft budget — fail fast beyond this

Future<void> main(List<String> args) async {
  final port = int.parse(Platform.environment['PORT'] ?? '8080');
  final region = Platform.environment['REGION'] ?? 'unknown';

  final router = Router()
    ..get('/health', (_) => Response.ok('ok'))
    ..get('/edge/ping', (Request req) => _pingHandler(req, region))
    ..post('/edge/process', (Request req) => _processHandler(req, region));

  final handler = const Pipeline()
      .addMiddleware(logRequests())
      .addMiddleware(_timeoutMiddleware(_maxProcessingMs))
      .addHandler(router.call);

  final server = await shelf_io.serve(handler, InternetAddress.anyIPv4, port);
  stdout.writeln('Edge handler listening on http://${server.address.host}:${server.port} region=$region');
}

// ── Ping — lightweight liveness and region probe ─────────────────────────────

Response _pingHandler(Request request, String region) {
  return _json({
    'status': 'ok',
    'region': region,
    'timestamp': DateTime.now().toUtc().toIso8601String(),
  });
}

// ── Process — stateless payload handler ──────────────────────────────────────

Future<Response> _processHandler(Request request, String region) async {
  final contentLength = int.tryParse(
    request.headers['content-length'] ?? '',
  );

  if (contentLength != null && contentLength > _maxPayloadBytes) {
    return _json({
      'error': 'Payload exceeds edge limit',
      'limitBytes': _maxPayloadBytes,
      'receivedBytes': contentLength,
    }, status: 413);
  }

  final body = await request.readAsString();
  if (body.trim().isEmpty) {
    return _json({'error': 'Request body is required'}, status: 400);
  }

  late Map<String, dynamic> payload;
  try {
    payload = jsonDecode(body) as Map<String, dynamic>;
  } on FormatException {
    return _json({'error': 'Body must be valid JSON'}, status: 400);
  }

  final started = DateTime.now();
  final result = _processPayload(payload);
  final elapsedMs = DateTime.now().difference(started).inMilliseconds;

  return _json({
    'region': region,
    'processingMs': elapsedMs,
    'input': payload,
    'output': result,
  });
}

Map<String, Object?> _processPayload(Map<String, dynamic> payload) {
  // Edge functions should do the minimum: validate, transform, route, respond.
  // Heavy computation, large allocations, and blocking I/O belong in a
  // background worker — not in the edge handler on the hot path.
  final operation = payload['operation']?.toString() ?? 'echo';

  return switch (operation) {
    'echo'      => {'operation': 'echo', 'data': payload['data']},
    'uppercase' => {
        'operation': 'uppercase',
        'data': payload['data']?.toString().toUpperCase(),
      },
    'count'     => {
        'operation': 'count',
        'characters': payload['data']?.toString().length ?? 0,
      },
    _           => {'operation': operation, 'error': 'Unknown operation'},
  };
}

// ── Timeout middleware ────────────────────────────────────────────────────────

Middleware _timeoutMiddleware(int maxMs) {
  return (Handler inner) {
    return (Request request) async {
      try {
        final response = await Future.value(inner(request)).timeout(
          Duration(milliseconds: maxMs),
          onTimeout: () => _json(
            {'error': 'Handler exceeded time budget', 'limitMs': maxMs},
            status: 503,
          ),
        );
        return response;
      } catch (e) {
        return _json({'error': 'Internal error: $e'}, status: 500);
      }
    };
  };
}

// ── Helpers ───────────────────────────────────────────────────────────────────

Response _json(Map<String, Object?> body, {int status = 200}) {
  return Response(
    status,
    body: const JsonEncoder.withIndent('  ').convert(body),
    headers: {'content-type': 'application/json'},
  );
}