import 'dart:async';
import 'dart:convert';
import 'dart:ffi';
import 'dart:io';
import 'dart:isolate';

import 'package:ffi/ffi.dart';

/// An error answer from the on-device bridge.
class LocalBridgeException implements Exception {
  const LocalBridgeException(this.message, {this.code});

  final String message;

  /// The network's own code (`FI.MAU.TELEGRAM.…`), or one of the library's:
  /// [notStarted], `UNKNOWN_LOGIN`, `WRONG_STEP`, `WRONG_STEP_TYPE`. Null when
  /// the library had nothing more specific than the message.
  final String? code;

  static const notStarted = 'NOT_STARTED';

  @override
  String toString() => 'LocalBridgeException: $message';
}

/// What the on-device bridge can be asked, as method name and JSON parameters.
///
/// The methods are listed in `go/cmd/libweftbridge/main.go`. An interface so
/// that what sits on top can be tested without the native library.
abstract interface class LocalBridgeApi {
  /// Throws a [LocalBridgeException] when the bridge answers with an error.
  Future<Object?> call(String method, [Map<String, Object?> params = const {}]);
}

typedef _EventNative = Void Function(Pointer<Utf8> json);
typedef _SetCallbackNative =
    Void Function(Pointer<NativeFunction<_EventNative>> callback);
typedef _SetCallbackDart =
    void Function(Pointer<NativeFunction<_EventNative>> callback);
typedef _FreeNative = Void Function(Pointer<Utf8> pointer);
typedef _FreeDart = void Function(Pointer<Utf8> pointer);
typedef _CallNative = Pointer<Utf8> Function(Pointer<Utf8> request);

/// The FFI binding over `libweftbridge`.
///
/// The library holds one bridge per process, so open it once.
class LocalBridge implements LocalBridgeApi {
  LocalBridge._(this._libraryPath, this._setCallback, this._free) {
    _callback = NativeCallable<_EventNative>.listener(_onEvent);
    _setCallback(_callback.nativeFunction);
  }

  /// Loads the library, from [libraryPath] or wherever the platform looks for
  /// [defaultLibraryName]. Throws an [ArgumentError] when it is not there.
  factory LocalBridge.open([String? libraryPath]) {
    final path = libraryPath ?? defaultLibraryName;
    final library = DynamicLibrary.open(path);
    return LocalBridge._(
      path,
      library.lookupFunction<_SetCallbackNative, _SetCallbackDart>(
        'wb_set_event_callback',
      ),
      library.lookupFunction<_FreeNative, _FreeDart>('wb_free'),
    );
  }

  static String get defaultLibraryName {
    if (Platform.isWindows) return 'libweftbridge.dll';
    if (Platform.isMacOS || Platform.isIOS) return 'libweftbridge.dylib';
    return 'libweftbridge.so';
  }

  final String _libraryPath;
  final _SetCallbackDart _setCallback;
  final _FreeDart _free;
  late final NativeCallable<_EventNative> _callback;
  final _events = StreamController<Map<String, Object?>>.broadcast();
  bool _closed = false;

  /// Everything the bridge reports, in order: messages, room changes, bridge
  /// status. The shape is `localmatrix.Event`. Nothing is kept for a late
  /// listener, so listen before [start].
  Stream<Map<String, Object?>> get events => _events.stream;

  /// Starts the bridge with its database and media under [dataDir], and
  /// reconnects accounts already signed in.
  ///
  /// Without [telegramApiId] and [telegramApiHash] the library looks for them
  /// in the environment and then in the credentials file; see the README.
  Future<void> start({
    required String dataDir,
    int? telegramApiId,
    String? telegramApiHash,
    String? deviceModel,
    bool debug = false,
  }) => call('start', {
    'data_dir': dataDir,
    'telegram_api_id': ?telegramApiId,
    'telegram_api_hash': ?telegramApiHash,
    'device_model': ?deviceModel,
    'debug': debug,
  });

  Future<void> stop() => call('stop');

  /// Runs on an isolate of its own: several methods block, and waiting on a QR
  /// code can block for as long as it is on screen.
  @override
  Future<Object?> call(
    String method, [
    Map<String, Object?> params = const {},
  ]) async {
    if (_closed) throw StateError('The local bridge is closed');
    final request = jsonEncode({'method': method, 'params': params});
    return decodeResponse(await _callInIsolate(_libraryPath, request));
  }

  /// Stops the bridge and lets go of the event callback.
  Future<void> close() async {
    if (_closed) return;
    try {
      await stop();
    } finally {
      _closed = true;
      // Returns only once no event is being delivered, so closing is safe.
      _setCallback(nullptr);
      _callback.close();
      await _events.close();
    }
  }

  void _onEvent(Pointer<Utf8> json) {
    final Object? event;
    try {
      event = jsonDecode(json.toDartString());
    } finally {
      _free(json); // the callback owns the string
    }
    if (event is Map<String, Object?> && !_events.isClosed) _events.add(event);
  }
}

// Top level, so that the closure sent to the isolate captures two strings and
// not the [LocalBridge] itself, which cannot be sent.
Future<String> _callInIsolate(String libraryPath, String request) =>
    Isolate.run(() {
      final library = DynamicLibrary.open(libraryPath);
      final call = library.lookupFunction<_CallNative, _CallNative>('wb_call');
      final free = library.lookupFunction<_FreeNative, _FreeDart>('wb_free');
      return using((arena) {
        final response = call(request.toNativeUtf8(allocator: arena));
        try {
          return response.toDartString();
        } finally {
          free(response);
        }
      });
    });

/// Unwraps `{"result": …}`, throwing for `{"error": …}`.
Object? decodeResponse(String response) {
  final json = jsonDecode(response) as Map<String, Object?>;
  final error = json['error'];
  if (error is Map) {
    final code = error['code'] as String?;
    throw LocalBridgeException(
      error['message'] as String? ?? 'Unknown error',
      code: code == 'ERROR' ? null : code,
    );
  }
  return json['result'];
}
