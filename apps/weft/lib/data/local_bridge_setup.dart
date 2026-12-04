import 'local_chat_source.dart';
import 'local_bridge_setup_native.dart'
    if (dart.library.js_interop) 'local_bridge_setup_stub.dart'
    as impl;

/// The on-device bridge as a chat source, or null where it is not turned on.
///
/// Developer-only for now: it is on when the environment variable
/// `WEFT_LOCAL_BRIDGE_LIB` names a built `libweftbridge`. The bridge keeps its
/// data under `WEFT_LOCAL_BRIDGE_DATA`, or the app's support directory, and
/// reads the Telegram credentials as its README describes. Sign in once with
/// `tgspike` against the same data directory.
LocalChatSource? openLocalBridgeSource() => impl.openLocalBridgeSource();
