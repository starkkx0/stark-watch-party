CREATE EXTENSION IF NOT EXISTS pgcrypto;
CREATE TABLE IF NOT EXISTS stark_parties (
 id uuid PRIMARY KEY DEFAULT gen_random_uuid(), invite_code char(8) NOT NULL UNIQUE,
 host_user_id uuid NOT NULL, content_title varchar(240) NOT NULL, stream_url text NOT NULL,
 poster_url text, playback_position double precision NOT NULL DEFAULT 0,
 is_playing boolean NOT NULL DEFAULT false, playback_updated_at timestamptz NOT NULL DEFAULT now(),
 created_at timestamptz NOT NULL DEFAULT now(), expires_at timestamptz NOT NULL DEFAULT now()+interval '6 hours', ended_at timestamptz
);
CREATE TABLE IF NOT EXISTS stark_party_members (
 party_id uuid NOT NULL REFERENCES stark_parties(id) ON DELETE CASCADE,
 user_id uuid NOT NULL, role varchar(8) NOT NULL CHECK(role IN ('host','guest')),
 display_name varchar(120) NOT NULL, joined_at timestamptz NOT NULL DEFAULT now(),
 last_seen_at timestamptz NOT NULL DEFAULT now(), left_at timestamptz,
 PRIMARY KEY(party_id,user_id)
);
CREATE UNIQUE INDEX IF NOT EXISTS stark_one_active_host_per_party ON stark_party_members(party_id) WHERE role='host' AND left_at IS NULL;
CREATE TABLE IF NOT EXISTS stark_party_messages (
 id uuid PRIMARY KEY DEFAULT gen_random_uuid(), party_id uuid NOT NULL REFERENCES stark_parties(id) ON DELETE CASCADE,
 user_id uuid NOT NULL, body varchar(1000) NOT NULL, created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS stark_party_messages_recent ON stark_party_messages(party_id,created_at DESC);
CREATE INDEX IF NOT EXISTS stark_party_members_presence ON stark_party_members(party_id,last_seen_at) WHERE left_at IS NULL;

ALTER TABLE stark_parties ADD COLUMN IF NOT EXISTS stream_variants jsonb NOT NULL DEFAULT '[]'::jsonb;
