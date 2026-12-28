STARK Watch Party player auto-hide fix

Files:
- index.html: updated player controls/title auto-hide behavior.
- server.js: current Watch Party backend, included unchanged.

Changes in index.html:
1. Removed the automatic showControls() call from the media "playing" event.
   Remote guest synchronization can seek/rebuffer and emit this event repeatedly,
   which was continually restarting the three-second controls timer.
2. Guest CSS now forces controls visible only while the controls are NOT hidden.
3. Existing title/control synchronization remains in place, so the in-video title
   hides with the controls.

The Watch Party playback/sync backend was not changed.
