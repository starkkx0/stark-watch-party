# STARK Watch Party API

Railway backend for STARK OTT Watch Party. Uses the existing Supabase project for authentication and PostgreSQL on Railway for party rooms, membership, chat, and playback state.

## Deploy on Railway

1. Upload these files to the root of a GitHub repository (for example `stark-watch-party`).
2. In Railway, connect the repository to the `stark-watch-party-api` service and select the `main` branch.
3. Set these service variables:
   - `NODE_ENV=production`
   - `PORT=3000`
   - `DATABASE_URL=${{Postgres.DATABASE_URL}}` (or your PostgreSQL service's equivalent reference)
   - `SUPABASE_URL=https://YOUR_PROJECT.supabase.co`
   - `SUPABASE_ANON_KEY=YOUR_SUPABASE_ANON_KEY`
4. Run `schema.sql` once against the Railway PostgreSQL database.
5. Deploy. The health endpoint is `/health`.

Do not commit real credentials or `.env` files to GitHub.

## Files

- `server.js` — Express and WebSocket API.
- `schema.sql` — PostgreSQL tables and indexes.
- `watch-party-client.js` — browser integration script; add it to the STARK OTT frontend separately and configure `window.STARK_WATCH_PARTY_API` as documented in the integration instructions.
- `package.json` — Node.js dependencies and start command.
