/// The worker: ONE isolate owns the libzb handle and the poll loop; the UI talks to it
/// over ports. This is the honest Flutter shape for a host-driven library
/// (README, "The C ABI library"): `zb_client_poll(handle, wait_ms)` BLOCKS the calling
/// thread for up to `wait_ms` when nothing arrives, and Dart's FFI holds the isolate
/// for the whole call — on the UI isolate that was a frozen frame every idle second.
///
/// Everything that touches the handle runs here: poll, flush, query, mutate, close.
/// libzb's client is single-threaded by contract (the host owns the thread). The one
/// exception is `zb_client_wake`, which libzb allows from any thread: the UI isolate
/// calls it with the handle's number after each message it sends.
///
/// Reports flow UI-ward as a stream, one per poll that changed something; commands
/// (query, mutate, flush, close, pause, resume) flow worker-ward and are answered by
/// id. Commands are served BETWEEN polls: the loop waits up to `pollWaitMs` on the
/// broker, then yields to the command port. A command ends that wait (the wake), so a
/// click reaches the handle at once, while an idle loop still sleeps its full wait.
///
/// The options are passed to libzb as they are (CLIENTS.md): the first run needs only
/// `bridgeUrl` and `invite` — libzb enrolls, keeps the identity beside the replica, and
/// renews the JWT from `poll` (§10jq, §10jt).
///
/// App lifecycle: `pause()` stops polling (the loop idles without touching the broker)
/// and `resume()` restarts it — `poll` then catches up on everything missed and
/// `flush` sends what was written meanwhile. The outbox is what makes the pause
/// harmless; iOS suspends the process anyway, Android and desktop do not.

library;

import 'dart:async';
import 'dart:isolate';

import 'native.dart';

class ZeBridgeWorker {
  ZeBridgeWorker._(this._toWorker, this._fromWorker, this._handle, this.principal, this.tenant, this.tenants, this.unseeded);

  final SendPort _toWorker;

  /// The worker's libzb handle: only ever passed to `ZeBridge.wake`, never used here.
  final int _handle;
  final ReceivePort _fromWorker;

  /// Who this device is (its enrolled principal). Read it here, never from the identity
  /// file: where libzb keeps that file is its own business (on Android, `no_backup/`).
  final String principal;

  /// The first membership (sorted), or the open tenant.
  final String tenant;

  /// Every membership resolved at connect (§10fn); `join`/`leave` move it from here on.
  final List<String> tenants;

  /// §10iz: what the first sync could not seed — `[{table, reason}]`, libzb's own words.
  /// Empty means every followed table is in the replica. A host that shows "usable"
  /// without reading this showed "usable in 15.8 s" over 0 rows once.
  final List<Map<String, dynamic>> unseeded;

  final _reports = StreamController<PollReport>.broadcast();
  final _pending = <int, Completer<dynamic>>{};
  int _nextId = 1;
  bool _closed = false;

  /// One report per poll that applied or seeded something.
  Stream<PollReport> get reports => _reports.stream;

  /// Spawn the worker, open the client there, run the first sync; resolves once the
  /// tenant is known (or throws with the worker's reason).
  static Future<ZeBridgeWorker> spawn(Map<String, dynamic> options,
      {int pollWaitMs = 100}) async {
    final fromWorker = ReceivePort();
    final ready = Completer<Map<String, dynamic>>();
    late final ZeBridgeWorker worker;
    late final StreamSubscription sub;
    SendPort? toWorker;

    sub = fromWorker.listen((msg) {
      final m = msg as Map<String, dynamic>;
      switch (m['type']) {
        case 'port':
          toWorker = m['port'] as SendPort;
          break;
        case 'ready':
          ready.complete(m);
          break;
        case 'fatal':
          if (!ready.isCompleted) ready.completeError(ZeBridgeException(m['error'] as String));
          break;
        case 'report':
          worker._reports
              .add(PollReport.fromJson(m['report'] as Map<String, dynamic>));
          break;
        case 'reply':
          final c = worker._pending.remove(m['id'] as int);
          if (c == null) break;
          if (m.containsKey('error')) {
            c.completeError(ZeBridgeException(m['error'] as String));
          } else {
            c.complete(m['result']);
          }
          break;
      }
    });

    await Isolate.spawn(
        _workerMain, _Boot(fromWorker.sendPort, options, pollWaitMs));
    final info = await ready.future;
    worker = ZeBridgeWorker._(
        toWorker!,
        fromWorker,
        info['handle'] as int,
        (info['principal'] as String?) ?? '',
        (info['tenant'] as String?) ?? '—',
        List<String>.from((info['tenants'] as List?) ?? const []),
        ((info['unseeded'] as List?) ?? const []).map((e) => Map<String, dynamic>.from(e as Map)).toList());
    // keep the subscription alive with the worker
    worker._sub = sub;
    return worker;
  }

  StreamSubscription? _sub;

  Future<T> _call<T>(String op, Map<String, dynamic> args) {
    if (_closed) return Future.error(Exception('worker closed'));
    final id = _nextId++;
    final c = Completer<T>();
    _pending[id] = c;
    _toWorker.send({'id': id, 'op': op, ...args});
    // The worker may be blocked in poll: end the wait, so the command runs now.
    ZeBridge.wake(_handle);
    return c.future;
  }

  /// Reads against the replica: any SQL, answered as a list of maps.
  Future<List<Map<String, dynamic>>> query(String sql,
      [List<dynamic> params = const []]) async {
    final rows = await _call<dynamic>('query', {'sql': sql, 'params': params});
    return (rows as List)
        .map((r) => Map<String, dynamic>.from(r as Map))
        .toList();
  }

  /// The blessed write path: optimistic locally, sent at once, judged upstream.
  Future<Map<String, dynamic>> mutate(String table, String op, Map<String, dynamic> key,
          [Map<String, dynamic>? values]) =>
      mutateWith(table, op, key, values: values);

  Future<Map<String, dynamic>> mutateWith(String table, String op, Map<String, dynamic> key,
      {Map<String, dynamic>? values, String? after, bool independent = false}) async =>
      Map<String, dynamic>.from(await _call<dynamic>('mutate', {
        'table': table, 'mop': op, 'key': key, 'values': values,
        'after': after, 'independent': independent,
      }) as Map);

  /// Send the outbox and collect verdicts (the loop does this after every poll; call
  /// it yourself to wait for a verdict).
  Future<Map<String, dynamic>> flush(int waitMs) async =>
      Map<String, dynamic>.from(
          await _call<dynamic>('flush', {'waitMs': waitMs}) as Map);

  /// A register stamp (the `t` of {v, t, w}), on the bridge's clock as estimated.
  Future<String> stamp() async => await _call<dynamic>('stamp', {}) as String;

  /// §10fn: follow one more tenant / drop one. Served between polls like the rest;
  /// a join seeds the tenant's chains before it answers, so it takes a moment.
  Future<List<String>> join(String tenant) async => List<String>.from(
      await _call<dynamic>('join', {'tenant': tenant}) as List);
  Future<List<String>> leave(String tenant) async => List<String>.from(
      await _call<dynamic>('leave', {'tenant': tenant}) as List);

  /// §10hj: ask a service (request/reply on the card's connection) — served between polls.
  Future<Map<String, dynamic>> request(
          String subject, Map<String, dynamic> payload,
          {int timeoutMs = 5000}) async =>
      Map<String, dynamic>.from(await _call<dynamic>('request', {
        'subject': subject,
        'payload': payload,
        'timeoutMs': timeoutMs
      }) as Map);

  /// §10hj: keep an answer in an on-demand table; returns the rows applied.
  /// §10ho: a core function of the library, by name — `mergeRegisters` for the route.
  Future<Map<String, dynamic>> call(
          String fn, Map<String, dynamic> args) async =>
      Map<String, dynamic>.from(
          await _call<dynamic>('call', {'fn': fn, 'args': args}) as Map);

  Future<int> ingest(String table, Map<String, dynamic> answer,
          [Map<String, dynamic>? scope]) async =>
      (await _call<dynamic>(
                  'ingest', {'table': table, 'answer': answer, 'scope': scope})
              as num)
          .toInt();

  /// Stop polling while the app is in the background; nothing touches the broker.
  void pause() => _toWorker.send({'op': 'pause'});

  /// Resume: the next poll catches up, the next flush sends what was written.
  void resume() => _toWorker.send({'op': 'resume'});

  Future<void> close() async {
    if (_closed) return;
    _closed = true;
    try {
      await _call<dynamic>('close', {}).timeout(const Duration(seconds: 5));
    } catch (_) {}
    await _sub?.cancel();
    _fromWorker.close();
    await _reports.close();
  }
}

class _Boot {
  _Boot(this.toUi, this.options, this.pollWaitMs);
  final SendPort toUi;
  final Map<String, dynamic> options;
  final int pollWaitMs;
}

/// The worker isolate. Static FFI lookups are per isolate, so the library is opened
/// again HERE; the handle lives and dies here.
Future<void> _workerMain(_Boot boot) async {
  final toUi = boot.toUi;
  final commands = ReceivePort();
  toUi.send({'type': 'port', 'port': commands.sendPort});

  ZeBridge zb;
  try {
    ZeBridge.init();
    zb = ZeBridge(boot.options);
    final info = zb.sync();
    toUi.send({
      'type': 'ready',
      'handle': zb.handle,
      'principal': info['principal'],
      'tenant': info['tenant'],
      'tenants': info['tenants'],
      'unseeded': info['unseeded'],
    });
  } catch (e) {
    toUi.send({'type': 'fatal', 'error': e.toString()});
    commands.close();
    return;
  }

  var paused = false;
  var closing = false;

  // Commands are served when the loop yields (between polls): query and mutate are
  // fast, so serving them inline keeps every handle call on this one isolate.
  commands.listen((msg) {
    final m = msg as Map;
    final op = m['op'] as String;
    final id = m['id'] as int?;
    void reply(dynamic result) {
      if (id != null) toUi.send({'type': 'reply', 'id': id, 'result': result});
    }

    void fail(Object e) {
      if (id != null) {
        toUi.send({'type': 'reply', 'id': id, 'error': e.toString()});
      }
    }

    try {
      switch (op) {
        case 'query':
          reply(zb.query(m['sql'] as String,
              List<dynamic>.from(m['params'] as List? ?? const [])));
          break;
        case 'mutate':
          reply(zb.mutateWith(
              m['table'] as String,
              m['mop'] as String,
              Map<String, dynamic>.from(m['key'] as Map),
              values: m['values'] == null
                  ? null
                  : Map<String, dynamic>.from(m['values'] as Map),
              after: m['after'] as String?, independent: m['independent'] as bool));
          break;
        case 'flush':
          reply(zb.flush(m['waitMs'] as int));
          break;
        case 'request':
          reply(zb.request(
              m['subject'] as String,
              Map<String, dynamic>.from(m['payload'] as Map),
              m['timeoutMs'] as int));
          break;
        case 'call':
          reply(ZeBridge.call(
              m['fn'] as String, Map<String, dynamic>.from(m['args'] as Map)));
          break;
        case 'ingest':
          reply(zb.ingest(
              m['table'] as String,
              Map<String, dynamic>.from(m['answer'] as Map),
              m['scope'] == null
                  ? null
                  : Map<String, dynamic>.from(m['scope'] as Map)));
          break;
        case 'stamp':
          reply(zb.stamp());
          break;
        case 'join':
          reply(zb.join(m['tenant'] as String));
          break;
        case 'leave':
          reply(zb.leave(m['tenant'] as String));
          break;
        case 'pause':
          paused = true;
          break;
        case 'resume':
          paused = false;
          break;
        case 'close':
          closing = true;
          reply(null);
          break;
        default:
          fail(Exception('unknown op $op'));
      }
    } catch (e) {
      fail(e);
    }
  });

  String? membership = 'observe';
  var connected = true;
  while (!closing) {
    if (paused) {
      await Future.delayed(const Duration(milliseconds: 200));
      continue;
    }
    try {
      final report = zb.poll(boot.pollWaitMs);
      final previous = membership;
      membership = report.membership;
      final wasConnected = connected;
      connected = report.connected;
      if (membership != previous || connected != wasConnected || report.changedTables.isNotEmpty ||
          report.seeded.isNotEmpty ||
          report.unreadable.isNotEmpty ||
          report.outcomes.isNotEmpty) {
        toUi.send({'type': 'report', 'report': report.toJson()});
      }
      zb.flush(0);
    } catch (e) {
      // the connection is gone, or the principal was revoked: say so, back off
      toUi.send({
        'type': 'report',
        'report': {
          'applied': 0,
          'settled': 0,
          'changed_tables': <String>[],
          'seeded': <String>[],
          'connected': connected,
          'error': e.toString()
        }
      });
      await Future.delayed(const Duration(seconds: 1));
    }
    // Yield: the command port's listener runs here, between two polls.
    await Future.delayed(Duration.zero);
  }

  zb.close();
  commands.close();
}
