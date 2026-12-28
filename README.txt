STARK WATCH PARTY – ADMIN / GUEST PLAYER PERMISSIONS

WHAT THIS UPDATE DOES

1. Guests can use their own player settings and features, including:
   - Video quality selection (local to that viewer/device)
   - Volume and mute
   - Fullscreen and Picture-in-Picture (when supported)
   - Display/aspect ratio, brightness/volume gestures, playback speed and other non-transport player options

2. Only the admin/host can:
   - Play or pause the room video
   - Seek or change the shared timestamp
   - Choose a movie, show, season or episode

3. The admin can switch the currently playing content by searching the existing STARK catalogue in the party room. A host selecting content from STARK's ordinary page/search also updates the active party.

4. Watch rooms support more than two participants for synchronized video and text chat. The current WebRTC voice calling in this build is one-to-one (two participants); group voice is not included.

5. Invite code is only returned/displayed to the host. Guests do not see it after joining.

INSTALLATION

A. GitHub repository (starkkx0/stark-watch-party), branch main:
   - Replace repository-root server.js with this ZIP's server.js.
   - Replace repository-root schema.sql with this ZIP's schema.sql.
   - Keep package.json at repository root and replace it with this ZIP's package.json if needed.
   - Commit the changes to main. Railway will build/deploy the API automatically.

B. STARK website:
   - Publish frontend/index.html as the website's index.html.
   - The file is based on the current STARK page and includes the party UI, role controls and catalogue picker.

DATABASE

Railway's Watch Party API service has a pre-deploy command that runs the repository-root schema.sql on the linked Railway Postgres before each deployment. That schema is idempotent and adds stream_variants if missing. No need to run it manually when deploying from this root layout.

IMPORTANT

- Do not upload this ZIP as a single ZIP file into the repository root. Extract it and replace the files at the paths above.
- Do not alter the existing m3u service.
- Do not commit Supabase secrets, JWTs, or database credentials.
- Guests cannot change the shared media/title or shared transport. Their quality preference remains local.
- Voice calling is currently point-to-point and only available for two participants, although room membership/video/text chat allow larger groups.

TEST PLAN

1. Publish the frontend and commit the API files to main.
2. Wait for the Railway API deployment to succeed.
3. Host creates a room from an on-demand online title.
4. Have two or more guest accounts join using the host's code.
5. On a guest, verify quality, volume, fullscreen, PiP and player options work without changing the shared position or title.
6. On a guest, verify play/pause, seeking/timestamp and episode/title selection are unavailable.
7. On host, search the STARK catalogue in the party room, select a movie or episode and verify all participants load it and remain synchronized.
