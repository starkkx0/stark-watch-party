# STARK Watch Party — same-domain website update

This update serves the STARK OTT frontend from the existing Watch Party API service.

## Files to place in the existing GitHub repository (`main`)

- Replace the repository-root `server.js` with this `server.js`.
- Keep the existing root `package.json` (the included copy is unchanged).
- Create/keep the `frontend` folder and put `frontend/index.html` there.
- Do NOT replace or delete `schema.sql`.
- Do NOT change Railway environment variables, the PostgreSQL service, or the existing pre-deploy command.

## Result

After Railway deploys successfully, the website opens at the same service domain:
`https://stark-watch-party-api-production.up.railway.app/`

The existing API routes (`/api/party/...`), `/health`, and `/ws` WebSocket endpoint remain in `server.js`. The frontend already points to the same Railway API URL.

## Upload on GitHub

1. Open `https://github.com/starkkx0/stark-watch-party`.
2. Select branch `main`.
3. Replace `server.js` with the included file.
4. Open/create folder `frontend` and upload `index.html` into it.
5. Commit the changes. Leave all other existing files alone.
6. Wait for the existing Railway API service deployment to finish.
7. Open the service domain above on another phone to test the website.

## Important

This package does not include database credentials, Supabase secrets, or a replacement schema. It does not create a new Railway service or modify your database. The server change only adds static frontend hosting after the existing API routes.
