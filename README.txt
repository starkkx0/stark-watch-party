STARK Watch Party — Event-Driven Sync Fix

Files
- index.html: updated player and Watch Party client logic.
- server.js: updated Watch Party backend.

What changed
- Removed the 400 ms continuous playback broadcast.
- Removed guest stall/waiting-based auto-seeking.
- Guests are not forced to seek when minimizing/restoring the app or when the WebSocket reconnects.
- A guest gets one initial alignment when joining a room; the same player/source is not realigned again just because the room UI reattaches.
- Admin play/pause actions publish a playback snapshot.
- Admin seeking publishes the target playhead with a short debounce and immediately again when the seek completes.
- Admin direct-stream quality changes publish the pre-switch timestamp and intended play state.
- Admin HLS quality changes publish the current timestamp.
- When a guest changes quality, the guest aligns to the latest admin timestamp after the new stream metadata is ready (or immediately for in-place HLS quality changes).
- Episode/Next changes continue to use the room content event and align guests once to the new episode.
- Room creation stores the creator's current playhead and play/pause state so the first guest starts at the correct position.
- Reconnecting the Watch Party socket does not itself trigger a playback seek.

Deployment
1. Replace the website's current index.html with this index.html.
2. Deploy this server.js to the Watch Party Railway service.
3. No database migration is required; it uses the existing playback_position, is_playing, and playback_updated_at columns.

Notes
- server.js is included because the create-room endpoint previously ignored the initial position sent by index.html.
- Inline JavaScript and server.js passed syntax checks, and the ZIP archive was integrity-checked.
- This package has not been run against your live Railway service or tested on your Android device in this session.
