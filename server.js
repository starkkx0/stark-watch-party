import 'dotenv/config';
import express from 'express';
import cors from 'cors';
import pg from 'pg';
import { createServer } from 'node:http';
import { WebSocketServer, WebSocket } from 'ws';
import { createClient } from '@supabase/supabase-js';
import { randomBytes, randomUUID } from 'node:crypto';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const { Pool } = pg;
const required = ['DATABASE_URL','SUPABASE_URL','SUPABASE_ANON_KEY'];
for (const key of required) if (!process.env[key]) throw new Error(`Missing environment variable ${key}`);
const pool = new Pool({ connectionString: process.env.DATABASE_URL, ssl: process.env.PGSSL === 'disable' ? false : { rejectUnauthorized: false }, max: 10 });
const authClient = createClient(process.env.SUPABASE_URL, process.env.SUPABASE_ANON_KEY, { auth: { persistSession:false, autoRefreshToken:false } });
const app = express();
const __dirname = path.dirname(fileURLToPath(import.meta.url));
const frontendDir = path.join(__dirname, 'frontend');
// With no allow-list configured, use the literal wildcard string. Do not use ['*']:
// the cors package treats that as an exact origin value and browsers reject it.
const configuredOrigins = String(process.env.ALLOWED_ORIGINS || '').split(',').map(x=>x.trim()).filter(Boolean);
const corsOrigin = configuredOrigins.length && !configuredOrigins.includes('*') ? configuredOrigins : '*';
app.use(cors({
  origin: corsOrigin,
  methods: ['GET','POST','OPTIONS'],
  allowedHeaders: ['Authorization','Content-Type'],
  credentials: false,
  maxAge: 86400
}));
app.use(express.json({ limit:'32kb' }));
const server = createServer(app);
const wss = new WebSocketServer({ noServer:true });
const sockets = new Map(); // partyId -> Set<ws>
// Broadcast playback over WebSocket immediately; persist the latest snapshot
// in a short debounce rather than writing to PostgreSQL on every sync tick.
const playbackPersistTimers = new Map();
const playbackSnapshots = new Map();
const livePlaybackSnapshots = new Map();
const partyControllers = new Map();
// Delegated room admins are stored separately so existing host/guest schemas
// and constraints remain compatible. The table columns inherit the exact
// party/user ID types from the existing application tables.
async function ensurePartyAdminsTable() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS stark_party_admins AS
    SELECT p.id AS party_id, m.user_id, m.user_id AS granted_by, now()::timestamptz AS granted_at
    FROM stark_parties p CROSS JOIN stark_party_members m
    WHERE false
  `);
  await pool.query(`CREATE UNIQUE INDEX IF NOT EXISTS stark_party_admins_party_user_uidx ON stark_party_admins(party_id,user_id)`);
}
function queuePlaybackPersist(partyId, snapshot) {
  playbackSnapshots.set(partyId, snapshot);
  if (playbackPersistTimers.has(partyId)) return;
  const timer = setTimeout(async () => {
    playbackPersistTimers.delete(partyId);
    const latest = playbackSnapshots.get(partyId);
    playbackSnapshots.delete(partyId);
    if (!latest) return;
    try {
      await pool.query(
        `UPDATE stark_parties SET playback_position=$2,is_playing=$3,playback_updated_at=to_timestamp($4 / 1000.0) WHERE id=$1 AND ended_at IS NULL`,
        [partyId, latest.playback_position, latest.is_playing, latest.server_time_ms]
      );
    } catch (error) {
      console.error('playback snapshot persistence failed', error);
    }
  }, 350);
  timer.unref();
  playbackPersistTimers.set(partyId, timer);
}

const auth = async (req,res,next) => {
  try {
    const token = String(req.headers.authorization || '').replace(/^Bearer\s+/i,'');
    if (!token) return res.status(401).json({error:'Sign in to use Watch Party.'});
    const { data, error } = await authClient.auth.getUser(token);
    if (error || !data?.user) return res.status(401).json({error:'Your STARK session is invalid or expired. Sign in again.'});
    req.user = data.user; req.token = token; next();
  } catch { res.status(401).json({error:'Could not verify your STARK account.'}); }
};
const broadcast = (partyId, payload, except=null) => {
  for (const ws of sockets.get(partyId) || []) if (ws !== except && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(payload));
};
function closePartySockets(partyId, reason='Room closed'){const pending=playbackPersistTimers.get(partyId);if(pending)clearTimeout(pending);playbackPersistTimers.delete(partyId);playbackSnapshots.delete(partyId);livePlaybackSnapshots.delete(partyId);partyControllers.delete(partyId);const peers=[...(sockets.get(partyId)||[])];for(const ws of peers){try{if(ws.readyState===WebSocket.OPEN)ws.close(4000,String(reason).slice(0,120));}catch{}}sockets.delete(partyId);}
async function cleanupTemporaryParties(){try{const {rows}=await pool.query(`DELETE FROM stark_parties p WHERE p.ended_at IS NOT NULL OR p.expires_at<=now() RETURNING p.id`);for(const row of rows){broadcast(row.id,{type:'ended',reason:'This temporary room has expired.'});closePartySockets(row.id,'Temporary room expired');}}catch(e){console.error('temporary room cleanup failed',e);}}
const cleanupTimer=setInterval(cleanupTemporaryParties,60_000);cleanupTimer.unref();
const safeParty = (r, includeInviteCode=false) => ({ id:r.id, ...(includeInviteCode ? {invite_code:r.invite_code} : {}), host_user_id:r.host_user_id, content_title:r.content_title, stream_url:r.stream_url, poster_url:r.poster_url, stream_variants:Array.isArray(r.stream_variants)?r.stream_variants:[], playback_position:Number(r.playback_position), is_playing:r.is_playing, playback_updated_at:r.playback_updated_at, expires_at:r.expires_at });
function validateVariants(value){if(!Array.isArray(value))return [];const seen=new Set();return value.slice(0,30).map(item=>({url:String(item?.url||''),quality:String(item?.quality||'Source').slice(0,40)})).filter(item=>{try{const u=new URL(item.url);if(!['http:','https:'].includes(u.protocol)||seen.has(item.url))return false;seen.add(item.url);return true;}catch{return false;}});}
async function member(partyId,userId) {
  const { rows } = await pool.query(`
    SELECT CASE
      WHEN m.role='host' THEN 'host'
      WHEN m.role='admin' OR EXISTS (
        SELECT 1 FROM stark_party_admins a WHERE a.party_id=m.party_id AND a.user_id=m.user_id
      ) THEN 'admin'
      ELSE 'guest'
    END AS role
    FROM stark_party_members m
    WHERE m.party_id=$1 AND m.user_id=$2 AND m.left_at IS NULL
  `,[partyId,userId]);
  return rows[0] || null;
}
const canControlPartyVideo = role => role === 'host' || role === 'admin';
async function profileDisplayName(req) {
  // Read the same canonical full_name used by the STARK Profile screen.
  // Use the signed-in user's JWT so Supabase Row Level Security remains in force.
  try {
    const userClient = createClient(process.env.SUPABASE_URL, process.env.SUPABASE_ANON_KEY, {
      global: { headers: { Authorization: `Bearer ${req.token}` } },
      auth: { persistSession: false, autoRefreshToken: false }
    });
    const { data, error } = await userClient
      .from('stark_profiles')
      .select('full_name')
      .eq('user_id', req.user.id)
      .maybeSingle();
    if (!error && typeof data?.full_name === 'string' && data.full_name.trim()) {
      return data.full_name.trim().slice(0, 120);
    }
  } catch (error) {
    console.warn('Could not read STARK profile display name; using auth metadata.', error?.message || error);
  }
  const metadata = req.user.user_metadata || {};
  const fallback = metadata.full_name || metadata.name || metadata.display_name || req.user.email?.split('@')[0] || 'Viewer';
  return String(fallback).trim().slice(0, 120) || 'Viewer';
}
async function getParty(id) { const { rows }=await pool.query('SELECT * FROM stark_parties WHERE id=$1 AND ended_at IS NULL AND expires_at>now()',[id]); return rows[0] || null; }
// Unofficial YouTube search through YouTube.js (InnerTube). No Google API key
// or YouTube Data API daily search quota is used. Results are cached in memory
// to reduce repeated requests to YouTube and protect the shared server IP.
const unofficialYoutubeCache = new Map();
const unofficialYoutubeInflight = new Map();
const unofficialYoutubeLastSearch = new Map();
let unofficialYoutubeClientPromise = null;
const YOUTUBE_CACHE_TTL_MS = 10 * 60 * 1000;
const YOUTUBE_CACHE_MAX = 400;
function ytText(value, fallback='') {
  if (value == null) return fallback;
  if (typeof value === 'string' || typeof value === 'number') return String(value);
  if (typeof value.text === 'string') return value.text;
  try { const rendered = value.toString(); return rendered === '[object Object]' ? fallback : rendered; }
  catch { return fallback; }
}
async function getUnofficialYoutubeClient() {
  if (!unofficialYoutubeClientPromise) {
    unofficialYoutubeClientPromise = (async () => {
      const { Innertube, UniversalCache } = await import('youtubei.js');
      return Innertube.create({
        lang: 'en', location: 'IN',
        cache: new UniversalCache(true),
        enable_session_cache: true,
        retrieve_player: false
      });
    })().catch(error => { unofficialYoutubeClientPromise = null; throw error; });
  }
  return unofficialYoutubeClientPromise;
}
function normalizeUnofficialYoutubeResults(searchResult) {
  // YouTube.js Search exposes the typed video collection as `videos`.
  // `results` can contain continuation/mixed renderer entries, so prefer videos.
  const candidates = [searchResult?.videos, searchResult?.results, searchResult?.items];
  const raw = candidates.find(value => Array.isArray(value)) || [];
  const seen = new Set();
  return raw.filter(item => {
    const kind = String(item?.type || item?.constructor?.type || '').toLowerCase();
    return !kind || kind.includes('video');
  }).map(item => {
    const videoId = String(item?.video_id || item?.id || item?.endpoint?.payload?.videoId || '').trim();
    if (!/^[A-Za-z0-9_-]{11}$/.test(videoId) || seen.has(videoId)) return null;
    seen.add(videoId);
    const thumbs = Array.isArray(item?.thumbnails) ? item.thumbnails : [];
    const author = item?.author?.name || item?.author?.title || item?.owner?.name || item?.channel?.name || '';
    return {
      videoId,
      title: ytText(item?.title, 'YouTube video').slice(0, 240),
      channel: ytText(author, 'YouTube').slice(0, 120),
      thumbnail: String(thumbs.at(-1)?.url || thumbs[0]?.url || '').slice(0, 2000)
    };
  }).filter(Boolean).slice(0, 12);
}
app.get('/api/video-search/youtube',auth,async(req,res)=>{
  const q=String(req.query.q||'').trim().replace(/\s+/g,' ').slice(0,160);
  const partyId=String(req.query.partyId||'').trim();
  if(q.length<2)return res.status(400).json({error:'Enter at least 2 characters to search YouTube.'});
  if(!partyId)return res.status(400).json({error:'Open a Watch Party before searching YouTube.'});
  // YouTube search is a Watch Party feature: only active room members may use it.
  const activeMember=await member(partyId,req.user.id);
  if(!activeMember)return res.status(403).json({error:'Join this Watch Party before searching YouTube.'});
  const cacheKey=q.toLocaleLowerCase('en');
  const cached=unofficialYoutubeCache.get(cacheKey);
  if(cached && cached.expiresAt>Date.now()){
    res.set('Cache-Control','private, max-age=300');
    return res.json({items:cached.items,cached:true,provider:'youtube.js'});
  }
  const now=Date.now(), previous=unofficialYoutubeLastSearch.get(req.user.id)||0;
  if(now-previous<700)return res.status(429).json({error:'Please wait a moment before searching again.'});
  unofficialYoutubeLastSearch.set(req.user.id,now);
  try{
    let pending=unofficialYoutubeInflight.get(cacheKey);
    if(!pending){
      pending=(async()=>{
        const client=await getUnofficialYoutubeClient();
        const result=await client.search(q,{type:'video'});
        const items=normalizeUnofficialYoutubeResults(result);
        unofficialYoutubeCache.set(cacheKey,{items,expiresAt:Date.now()+YOUTUBE_CACHE_TTL_MS});
        if(unofficialYoutubeCache.size>YOUTUBE_CACHE_MAX){
          const oldest=unofficialYoutubeCache.keys().next().value;
          if(oldest)unofficialYoutubeCache.delete(oldest);
        }
        return items;
      })().finally(()=>unofficialYoutubeInflight.delete(cacheKey));
      unofficialYoutubeInflight.set(cacheKey,pending);
    }
    const items=await pending;
    res.set('Cache-Control','private, max-age=300');
    res.json({items,cached:false,provider:'youtube.js'});
  }catch(e){
    const missing=/Cannot find package|ERR_MODULE_NOT_FOUND|Cannot find module/i.test(String(e?.message||e));
    console.error('Unofficial YouTube search failed:',e?.message||e);
    res.status(missing?503:502).json({error:missing
      ? 'Unofficial YouTube search is not installed. Run: npm install youtubei.js'
      : 'YouTube search is temporarily unavailable. Please try again shortly.'});
  }
});
app.get('/health',(_req,res)=>res.json({ok:true,service:'stark-watch-party'}));
app.post('/api/party/create',auth,async(req,res)=>{
  try {
    const body = req.body || {};
    const rawTitle = typeof body.title === 'string' ? body.title.trim() : '';
    // Empty rooms are valid: the host can select a STARK catalogue, YouTube,
    // or direct-URL video after the room has been created.
    const title = (rawTitle || 'STARK Watch Party').slice(0, 240);
    const rawStreamUrl = typeof body.streamUrl === 'string' ? body.streamUrl.trim() : '';
    let streamUrl = '';
    if (rawStreamUrl) {
      let parsedStreamUrl;
      try {
        parsedStreamUrl = new URL(rawStreamUrl);
      } catch {
        return res.status(400).json({error:'Choose a valid HTTP(S) video URL, or leave the video empty.'});
      }
      if (!['http:', 'https:'].includes(parsedStreamUrl.protocol)) {
        return res.status(400).json({error:'Choose a valid HTTP(S) video URL, or leave the video empty.'});
      }
      streamUrl = parsedStreamUrl.href;
    }
    const hasVideo = Boolean(streamUrl);
    const posterUrl = hasVideo && typeof body.posterUrl === 'string' ? body.posterUrl.slice(0, 2000) : null;
    const streamVariants = hasVideo ? validateVariants(body.streamVariants) : [];
    const displayName = await profileDisplayName(req);
    // Do not carry playback state from the device into an empty room.
    const position = hasVideo ? Math.max(0, Math.min(Number(body.position) || 0, 86400)) : 0;
    const isPlaying = hasVideo && !!body.isPlaying;
    const code=randomBytes(4).toString('hex').toUpperCase();
    const client=await pool.connect();
    try {
      await client.query('BEGIN');
      // Serialize room creation for this account, then reuse its still-valid
      // room when one already exists. This also protects against double taps
      // and multiple devices creating duplicate active rooms.
      await client.query('SELECT pg_advisory_xact_lock(941025, hashtext($1))',[req.user.id]);
      const {rows:existingRooms}=await client.query(
        `SELECT * FROM stark_parties
         WHERE host_user_id=$1 AND ended_at IS NULL AND expires_at>now()
         ORDER BY expires_at DESC LIMIT 1 FOR UPDATE`,
        [req.user.id]
      );
      if(existingRooms[0]){
        const existing=existingRooms[0];
        await client.query(
          `INSERT INTO stark_party_members(party_id,user_id,role,display_name)
           VALUES($1,$2,'host',$3)
           ON CONFLICT(party_id,user_id) DO UPDATE
           SET role='host',display_name=EXCLUDED.display_name,joined_at=now(),last_seen_at=now(),left_at=NULL`,
          [existing.id,req.user.id,displayName]
        );
        await client.query('COMMIT');
        broadcast(existing.id,{type:'participants'});
        return res.json({party:safeParty(existing,true),reused:true});
      }
      const {rows}=await client.query(
        `INSERT INTO stark_parties(invite_code,host_user_id,content_title,stream_url,poster_url,stream_variants,playback_position,is_playing,playback_updated_at)
         VALUES($1,$2,$3,$4,$5,$6::jsonb,$7,$8,now()) RETURNING *`,
        [code,req.user.id,title,streamUrl,posterUrl,JSON.stringify(streamVariants),position,isPlaying]
      );
      const p=rows[0];
      await client.query(`INSERT INTO stark_party_members(party_id,user_id,role,display_name) VALUES($1,$2,'host',$3)`,[p.id,req.user.id,displayName]);
      await client.query('COMMIT');
      livePlaybackSnapshots.set(p.id,{playback_position:position,is_playing:isPlaying,server_time_ms:Date.now()});
      res.json({party:safeParty(p,true)});
    } catch(e){await client.query('ROLLBACK');throw e;} finally{client.release();}
  } catch(e){console.error(e);res.status(500).json({error:'Could not create the watch party.'});}
});
app.post('/api/party/join',auth,async(req,res)=>{
  const code=String(req.body?.code||'').trim().toUpperCase();
  if(!/^[A-F0-9]{8}$/.test(code))return res.status(400).json({error:'Enter the 8-character invite code.'});
  const client=await pool.connect();
  try {
    await client.query('BEGIN');
    const {rows}=await client.query('SELECT * FROM stark_parties WHERE invite_code=$1 AND ended_at IS NULL AND expires_at>now() FOR UPDATE',[code]);
    const p=rows[0];
    if(!p)throw Object.assign(new Error('Party not found or expired.'),{status:404});
    const displayName = await profileDisplayName(req);
    if(p.host_user_id===req.user.id){
      // A host can leave and rejoin the same room later using the saved code.
      // Restore their host membership instead of creating a replacement room.
      await client.query(
        `INSERT INTO stark_party_members(party_id,user_id,role,display_name)
         VALUES($1,$2,'host',$3)
         ON CONFLICT(party_id,user_id) DO UPDATE
         SET role='host',display_name=EXCLUDED.display_name,joined_at=now(),last_seen_at=now(),left_at=NULL`,
        [p.id,req.user.id,displayName]
      );
      await client.query('COMMIT');
      broadcast(p.id,{type:'participants'});
      return res.json({party:safeParty(p,true),reused:true});
    }
    const {rows:existing}=await client.query('SELECT * FROM stark_party_members WHERE party_id=$1 AND user_id=$2 AND left_at IS NULL',[p.id,req.user.id]);
    if(!existing.length){
      await client.query(`INSERT INTO stark_party_members(party_id,user_id,role,display_name) VALUES($1,$2,'guest',$3) ON CONFLICT(party_id,user_id) DO UPDATE SET role='guest',display_name=EXCLUDED.display_name,joined_at=now(),last_seen_at=now(),left_at=NULL`,[p.id,req.user.id,displayName]);
    }
    await client.query('COMMIT');
    broadcast(p.id,{type:'participants'});
    res.json({party:safeParty(p,false)});
  } catch(e){
    await client.query('ROLLBACK').catch(()=>{});
    res.status(e.status||500).json({error:e.message||'Could not join party.'});
  } finally { client.release(); }
});
app.get('/api/party/:id',auth,async(req,res)=>{
  try{
    const p=await getParty(req.params.id);
    if(!p)return res.status(404).json({error:'Party has ended.'});
    const me=await member(p.id,req.user.id);
    if(!me)return res.status(403).json({error:'You are not a member of this party.'});
    const displayName=await profileDisplayName(req);
    await pool.query(`UPDATE stark_party_members SET display_name=$3,last_seen_at=now() WHERE party_id=$1 AND user_id=$2 AND left_at IS NULL`,[p.id,req.user.id,displayName]);
    const {rows:messages}=await pool.query(`SELECT id,user_id,body,created_at FROM stark_party_messages WHERE party_id=$1 ORDER BY created_at DESC LIMIT 100`,[p.id]);
    const {rows:members}=await pool.query(`
      SELECT m.user_id,
        CASE WHEN m.role='host' THEN 'host'
             WHEN m.role='admin' OR EXISTS(SELECT 1 FROM stark_party_admins a WHERE a.party_id=m.party_id AND a.user_id=m.user_id) THEN 'admin'
             ELSE 'guest' END AS role,
        m.display_name,m.last_seen_at
      FROM stark_party_members m
      WHERE m.party_id=$1 AND m.left_at IS NULL AND m.last_seen_at>now()-interval '75 seconds'
      ORDER BY m.joined_at
    `,[p.id]);
    res.json({party:{...safeParty(p,me.role==='host'),role:me.role},role:me.role,controllerUserId:partyControllers.get(p.id)||p.host_user_id,messages:messages.reverse(),members});
  }catch(e){console.error('party load failed',e);res.status(500).json({error:'Could not load party.'});}
});
app.post('/api/party/:id/message',auth,async(req,res)=>{try{if(!await member(req.params.id,req.user.id))return res.status(403).json({error:'Not a party member.'});const body=String(req.body?.body||'').trim();if(!body||body.length>1000)return res.status(400).json({error:'Message must be 1–1000 characters.'});const {rows}=await pool.query(`INSERT INTO stark_party_messages(party_id,user_id,body) VALUES($1,$2,$3) RETURNING id,user_id,body,created_at`,[req.params.id,req.user.id,body]);broadcast(req.params.id,{type:'message',message:rows[0]});res.json({message:rows[0]});}catch(e){res.status(500).json({error:'Could not send message.'});}});
app.post('/api/party/:id/content',auth,async(req,res)=>{
  try {
    const m=await member(req.params.id,req.user.id);
    if(!m)return res.status(403).json({error:'Not a party member.'});
    if(!canControlPartyVideo(m.role))return res.status(403).json({error:'Only the Host or a room Admin can change the room title or episode.'});
    const title=String(req.body?.title||'').trim();
    const streamUrl=String(req.body?.streamUrl||'').trim();
    if(!title||title.length>240||!/^https?:\/\//i.test(streamUrl))return res.status(400).json({error:'Choose a valid online movie or episode from the STARK catalogue.'});
    const variants=validateVariants(req.body?.streamVariants);
    const posterUrl=typeof req.body?.posterUrl==='string'?req.body.posterUrl.slice(0,2000):null;
    const isPlaying=!!req.body?.isPlaying;
    const {rows}=await pool.query(`UPDATE stark_parties SET content_title=$2,stream_url=$3,poster_url=$4,stream_variants=$5::jsonb,playback_position=0,is_playing=$6,playback_updated_at=now() WHERE id=$1 AND ended_at IS NULL AND expires_at>now() RETURNING *`,[req.params.id,title,streamUrl,posterUrl,JSON.stringify(variants),isPlaying]);
    if(!rows[0])return res.status(404).json({error:'Party has ended.'});
    livePlaybackSnapshots.set(req.params.id,{playback_position:0,is_playing:isPlaying,server_time_ms:Date.now()});
    partyControllers.set(req.params.id,req.user.id);
    const party=safeParty(rows[0],m.role==='host');
    broadcast(req.params.id,{type:'content',party:safeParty(rows[0],false),from:req.user.id,controllerUserId:req.user.id});
    res.json({party,controllerUserId:req.user.id});
  } catch(e){console.error(e);res.status(500).json({error:'Could not change the room title.'});}
});
app.post('/api/party/:id/admin',auth,async(req,res)=>{
  try{
    const partyId=req.params.id;
    const requester=await member(partyId,req.user.id);
    if(!requester)return res.status(403).json({error:'Not a party member.'});
    if(requester.role!=='host')return res.status(403).json({error:'Only the Host who created this room can manage Admins.'});
    const targetUserId=String(req.body?.userId||'').trim();
    const action=String(req.body?.action||'').trim().toLowerCase();
    if(!/^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(targetUserId))
      return res.status(400).json({error:'Choose a valid room member.'});
    if(!['grant','revoke'].includes(action))return res.status(400).json({error:'Choose whether to make or remove an Admin.'});
    const target=await member(partyId,targetUserId);
    if(!target)return res.status(404).json({error:'That user is no longer an active room member.'});
    if(target.role==='host')return res.status(400).json({error:'The room Host cannot be changed.'});
    if(action==='grant'){
      await pool.query(`INSERT INTO stark_party_admins(party_id,user_id,granted_by,granted_at)
        VALUES($1,$2,$3,now()) ON CONFLICT(party_id,user_id)
        DO UPDATE SET granted_by=EXCLUDED.granted_by,granted_at=now()`,[partyId,targetUserId,req.user.id]);
    }else{
      await pool.query(`DELETE FROM stark_party_admins WHERE party_id=$1 AND user_id=$2`,[partyId,targetUserId]);
      if(partyControllers.get(partyId)===targetUserId){
        const {rows:controllers}=await pool.query(`
          SELECT m.user_id,m.role FROM stark_party_members m
          WHERE m.party_id=$1 AND m.left_at IS NULL
            AND (m.role='host' OR EXISTS(SELECT 1 FROM stark_party_admins a WHERE a.party_id=m.party_id AND a.user_id=m.user_id))
          ORDER BY CASE WHEN m.role='host' THEN 0 ELSE 1 END,m.joined_at LIMIT 1
        `,[partyId]);
        const {rows:room}=await pool.query(`SELECT host_user_id FROM stark_parties WHERE id=$1`,[partyId]);
        const nextController=controllers[0]?.user_id||room[0]?.host_user_id||null;
        if(nextController){
          partyControllers.set(partyId,nextController);
          broadcast(partyId,{type:'controller',controllerUserId:nextController});
        }else partyControllers.delete(partyId);
      }
    }
    broadcast(partyId,{type:'participants'});
    res.json({ok:true,userId:targetUserId,role:action==='grant'?'admin':'guest'});
  }catch(e){
    console.error('party admin role update failed',e);
    res.status(500).json({error:'Could not update this member’s Admin access.'});
  }
});
app.post('/api/party/:id/playback',auth,async(req,res)=>{try{const m=await member(req.params.id,req.user.id);if(!m)return res.status(403).json({error:'Not a party member.'});if(!canControlPartyVideo(m.role))return res.status(403).json({error:'Only the Host or a room Admin can control playback.'});const pos=Math.max(0,Math.min(Number(req.body?.position)||0,86400));const playing=!!req.body?.isPlaying;const {rows}=await pool.query(`UPDATE stark_parties SET playback_position=$2,is_playing=$3,playback_updated_at=now() WHERE id=$1 AND ended_at IS NULL RETURNING *`,[req.params.id,pos,playing]);if(!rows[0])return res.status(404).json({error:'Party has ended.'});livePlaybackSnapshots.set(req.params.id,{playback_position:pos,is_playing:playing,server_time_ms:Date.now()});partyControllers.set(req.params.id,req.user.id);const party=safeParty(rows[0],false);broadcast(req.params.id,{type:'playback',party,controllerUserId:req.user.id});res.json({party:safeParty(rows[0],m.role==='host'),controllerUserId:req.user.id});}catch(e){res.status(500).json({error:'Could not synchronize playback.'});}});
app.post('/api/party/:id/heartbeat',auth,async(req,res)=>{try{const {rowCount}=await pool.query(`UPDATE stark_party_members SET last_seen_at=now() WHERE party_id=$1 AND user_id=$2 AND left_at IS NULL`,[req.params.id,req.user.id]);if(!rowCount)return res.status(403).json({error:'Not a party member.'});res.json({ok:true});}catch{res.status(500).json({error:'Heartbeat failed.'});}});
app.get('/api/party/:id/members',auth,async(req,res)=>{
  try{
    if(!await member(req.params.id,req.user.id))return res.status(403).json({error:'Not a party member.'});
    const {rows}=await pool.query(`
      SELECT m.user_id,
        CASE WHEN m.role='host' THEN 'host'
             WHEN m.role='admin' OR EXISTS(SELECT 1 FROM stark_party_admins a WHERE a.party_id=m.party_id AND a.user_id=m.user_id) THEN 'admin'
             ELSE 'guest' END AS role,
        m.display_name,m.last_seen_at
      FROM stark_party_members m
      WHERE m.party_id=$1 AND m.left_at IS NULL AND m.last_seen_at>now()-interval '75 seconds'
      ORDER BY m.joined_at
    `,[req.params.id]);
    res.json({members:rows});
  }catch{res.status(500).json({error:'Could not load members.'});}
});
app.post('/api/party/:id/leave',auth,async(req,res)=>{
  const id=req.params.id,client=await pool.connect();
  try{
    await client.query('BEGIN');
    const {rows:partyRows}=await client.query('SELECT id,host_user_id FROM stark_parties WHERE id=$1 FOR UPDATE',[id]);
    if(!partyRows.length){await client.query('COMMIT');return res.json({ok:true,deleted:true});}
    const {rows:members}=await client.query('SELECT role FROM stark_party_members WHERE party_id=$1 AND user_id=$2 AND left_at IS NULL FOR UPDATE',[id,req.user.id]);
    if(!members.length){await client.query('COMMIT');return res.json({ok:true});}
    if(members[0].role==='host'){
      // Mark the host as away, but preserve the room and invite code so the
      // same host can reopen it from Recent Rooms before its normal expiry.
      await client.query('UPDATE stark_party_members SET left_at=now() WHERE party_id=$1 AND user_id=$2',[id,req.user.id]);
    }else{
      await client.query('DELETE FROM stark_party_members WHERE party_id=$1 AND user_id=$2',[id,req.user.id]);
    }
    await client.query('COMMIT');
    if(partyControllers.get(id)===req.user.id){
      const {rows:controllers}=await pool.query(`
        SELECT m.user_id,m.role FROM stark_party_members m
        WHERE m.party_id=$1 AND m.left_at IS NULL
          AND (m.role='host' OR EXISTS(SELECT 1 FROM stark_party_admins a WHERE a.party_id=m.party_id AND a.user_id=m.user_id))
        ORDER BY CASE WHEN m.role='host' THEN 0 ELSE 1 END,m.joined_at LIMIT 1
      `,[id]);
      const nextController=controllers[0]?.user_id||partyRows[0].host_user_id;
      partyControllers.set(id,nextController);
      broadcast(id,{type:'controller',controllerUserId:nextController});
    }
    broadcast(id,{type:'participants'});
    res.json({ok:true,deleted:false});
  }catch(e){
    await client.query('ROLLBACK').catch(()=>{});
    console.error('leave room cleanup failed',e);
    res.status(500).json({error:'Could not leave party.'});
  }finally{client.release();}
});

// Serve the STARK OTT website on this same Railway service/domain.
// Registered after the API routes so existing /api/* and /health endpoints keep priority.
app.use(express.static(frontendDir, { index: 'index.html' }));

wss.on('connection',ws=>{
  let userId=null,partyId=null,role=null;
  const authTimer=setTimeout(()=>ws.close(4401,'Authenticate first'),7000);
  ws.on('message',async raw=>{
    try {
      const msg=JSON.parse(raw.toString());
      if(!userId){
        if(msg.type!=='auth'||!msg.token||!msg.partyId)throw new Error('Authentication required');
        const {data,error}=await authClient.auth.getUser(msg.token);
        if(error||!data?.user)throw new Error('Invalid session');
        const p=await getParty(msg.partyId);
        if(!p)throw new Error('Party unavailable');
        const m=await member(p.id,data.user.id);
        if(!m)throw new Error('Not a party member');
        userId=data.user.id;partyId=p.id;role=m.role;
        if(!partyControllers.has(partyId))partyControllers.set(partyId,p.host_user_id);
        clearTimeout(authTimer);
        (sockets.get(partyId)||sockets.set(partyId,new Set()).get(partyId)).add(ws);
        const readyParty=safeParty(p,m.role==='host');
        const liveSnapshot=livePlaybackSnapshots.get(partyId);
        if(liveSnapshot&&Date.now()-liveSnapshot.server_time_ms<5000){
          readyParty.playback_position=liveSnapshot.playback_position;
          readyParty.is_playing=liveSnapshot.is_playing;
          readyParty.playback_updated_at=new Date(liveSnapshot.server_time_ms).toISOString();
        }
        ws.send(JSON.stringify({type:'ready',party:readyParty,role:m.role,controllerUserId:partyControllers.get(partyId)||p.host_user_id}));
        broadcast(partyId,{type:'participants'},ws);
        return;
      }

      if(msg.type==='time-ping'){
        const sent=Number(msg.client_send_ms);
        if(Number.isFinite(sent))ws.send(JSON.stringify({type:'time-pong',client_send_ms:sent,server_time_ms:Date.now()}));
        return;
      }

      if(msg.type==='playback'){
        // Re-check current role on every control message so a Host's promotion
        // or revocation takes effect immediately for existing WebSocket sessions.
        const currentMember=await member(partyId,userId);
        role=currentMember?.role||null;
        if(!canControlPartyVideo(role))throw new Error('Only the Host or a room Admin can control playback.');
        const position=Math.max(0,Math.min(Number(msg.position)||0,86400));
        const isPlaying=!!msg.isPlaying;
        const receivedAtMs=Date.now();
        const sampledAtMs=Number(msg.sampled_at_server_ms);
        // Use the host's clock-synchronized sample time when plausible. This
        // accounts for the host-to-Railway transit before the server rebroadcasts.
        const serverTimeMs=Number.isFinite(sampledAtMs)&&sampledAtMs>=receivedAtMs-2000&&sampledAtMs<=receivedAtMs+100
          ? sampledAtMs : receivedAtMs;
        const party={
          id:partyId,
          playback_position:position,
          is_playing:isPlaying,
          playback_updated_at:new Date(serverTimeMs).toISOString()
        };
        const liveSnapshot={playback_position:position,is_playing:isPlaying,server_time_ms:serverTimeMs};
        livePlaybackSnapshots.set(partyId,liveSnapshot);
        partyControllers.set(partyId,userId);
        queuePlaybackPersist(partyId,{...party,server_time_ms:serverTimeMs});
        broadcast(partyId,{type:'playback',party,controllerUserId:userId},ws);
        return;
      }

      if(['voice-join','voice-here','voice-offer','voice-answer','voice-ice','voice-left','voice-end'].includes(msg.type)){
        const payload=msg.payload&&typeof msg.payload==='object'?msg.payload:{};
        // Relay only inside the authenticated party. The optional `to` field lets
        // clients route WebRTC offers, answers and ICE candidates to one peer.
        broadcast(partyId,{...payload,type:msg.type,from:userId},ws);
        return;
      }
    } catch(e) {
      if(ws.readyState===WebSocket.OPEN)ws.send(JSON.stringify({type:'error',message:e.message}));
      if(!userId)ws.close(4403,'Forbidden');
    }
  });
  ws.on('close',()=>{
    clearTimeout(authTimer);
    if(partyId){
      sockets.get(partyId)?.delete(ws);
      if(sockets.get(partyId)?.size===0)sockets.delete(partyId);
      broadcast(partyId,{type:'participants'});
    }
  });
});
server.on('upgrade',(req,socket,head)=>{if(req.url==='/ws'){wss.handleUpgrade(req,socket,head,ws=>wss.emit('connection',ws,req));}else socket.destroy();});
const port=Number(process.env.PORT||3000);
ensurePartyAdminsTable()
  .then(()=>server.listen(port,'0.0.0.0',()=>console.log(`STARK Watch Party listening on ${port}`)))
  .catch(error=>{console.error('Could not initialize Watch Party Admin roles:',error);process.exitCode=1;});
