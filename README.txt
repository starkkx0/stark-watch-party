STARK WATCH PARTY FIX

1) API CORS fix
   Upload API/server.js to the ROOT of your GitHub repository starkkx0/stark-watch-party, replacing the existing server.js.
   Commit to the main branch. Railway will build the API again automatically.

2) Frontend icon fix
   Replace the index.html on the website that serves your STARK OTT frontend with FRONTEND/index.html.
   This version uses inline SVG icons instead of relying on the Font Awesome webfont for the Watch Party button and header.

The API address and existing Supabase client integration are retained. No secrets are added to these files.

IMPORTANT: The Railway PostgreSQL schema still needs to be applied once. Run the existing schema.sql against the Railway Postgres database if you have not already done so.
