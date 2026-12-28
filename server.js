import 'dotenv/config';
import express from 'express';
import cors from 'cors';
import pg from 'pg';
import { createServer } from 'node:http';
import { WebSocketServer, WebSocket } from 'ws';
import { createClient } from '@supabase/supabase-js';
import { createHash, randomBytes, randomUUID } from 'node:crypto';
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

function cancelQueuedPersist(partyId) {
  clearTimeout(playbackPersistTimers.get(partyId));
  playbackPersistTimers.delete(partyId);
  playbackSnapshots.delete(partyId);
}
// Where playback is right now: the last known snapshot plus the time elapsed
// since it was taken (only while playing).
function currentPlayback(row) {
  const live = livePlaybackSnapshots.get(row.id);
  const position = Number(live ? live.playback_position : row.playback_position);
  const playing = live ? live.is_playing : row.is_playing;
  const takenAt = live ? live.server_time_ms : new Date(row.playback_updated_at).getTime();
  const now = Date.now();
  const elapsed = playing && Number.isFinite(takenAt) ? Math.max(0, now - takenAt) / 1000 : 0;
  return { playback_position: Math.min(position + elapsed, 86400), is_playing: playing, playback_updated_at: new Date(now).toISOString(), server_time_ms: now };
}

// Short-lived caches so each request does not pay a Supabase round trip.
const AUTH_TTL_MS = 30_000, NAME_TTL_MS = 60_000, CACHE_MAX = 1000;
const authCache = new Map(), nameCache = new Map();
function cacheSet(cache, key, value, expiresAt) {
  if (cache.size >= CACHE_MAX) cache.delete(cache.keys().next().value);
  cache.set(key, { value, expiresAt });
}
function cacheGet(cache, key) {
  const hit = cache.get(key);
  if (hit && hit.expiresAt > Date.now()) return hit.value;
  cache.delete(key);
  return null;
}
async function verifyToken(token) {
  const key = createHash('sha256').update(token).digest('base64');
  const cached = cacheGet(authCache, key);
  if (cached) return cached;
  const { data, error } = await authClient.auth.getUser(token);
  if (error || !data?.user) return null;
  let tokenExpiry = Infinity;
  try { tokenExpiry = JSON.parse(Buffer.from(token.split('.')[1], 'base64url')).exp * 1000 || Infinity; } catch {}
  cacheSet(authCache, key, data.user, Math.min(Date.now() + AUTH_TTL_MS, tokenExpiry));
  return data.user;
}

const auth = async (req,res,next) => {
  try {
    const token = String(req.headers.authorization || '').replace(/^Bearer\s+/i,'');
    if (!token) return res.status(401).json({error:'Sign in to use Watch Party.'});
    const user = await verifyToken(token);
    if (!user) return res.status(401).json({error:'Your STARK session is invalid or expired. Sign in again.'});
    req.user = user; req.token = token; next();
  } catch { res.status(401).json({error:'Could not verify your STARK account.'}); }
};
const broadcast = (partyId, payload, except=null) => {
  const data = JSON.stringify(payload);
  for (const ws of sockets.get(partyId) || []) if (ws !== except && ws.readyState === WebSocket.OPEN) ws.send(data);
};
// Drop a departed user's sockets at once so they receive nothing further.
function closeUserSockets(partyId, userId) {
  const peers = sockets.get(partyId);
  if (!peers) return;
  for (const ws of [...peers]) if (ws.userId === userId) { peers.delete(ws); ws.close(4001, 'Left the party'); }
  if (!peers.size) sockets.delete(partyId);
}
function closePartySockets(partyId, reason='Room closed'){const pending=playbackPersistTimers.get(partyId);if(pending)clearTimeout(pending);playbackPersistTimers.delete(partyId);playbackSnapshots.delete(partyId);livePlaybackSnapshots.delete(partyId);const peers=[...(sockets.get(partyId)||[])];for(const ws of peers){try{if(ws.readyState===WebSocket.OPEN)ws.close(4000,String(reason).slice(0,120));}catch{}}sockets.delete(partyId);}
async function cleanupTemporaryParties(){try{const {rows}=await pool.query(`DELETE FROM stark_parties p WHERE p.ended_at IS NOT NULL OR p.expires_at<=now() OR NOT EXISTS (SELECT 1 FROM stark_party_members m WHERE m.party_id=p.id AND m.left_at IS NULL AND m.last_seen_at>now()-interval '75 seconds') RETURNING p.id`);for(const row of rows){broadcast(row.id,{type:'ended',reason:'This temporary room has expired or everyone has left.'});closePartySockets(row.id,'Temporary room deleted');}}catch(e){console.error('temporary room cleanup failed',e);}}
const cleanupTimer=setInterval(cleanupTemporaryParties,60_000);cleanupTimer.unref();
const safeParty = (r, includeInviteCode=false) => ({ id:r.id, ...(includeInviteCode ? {invite_code:r.invite_code} : {}), host_user_id:r.host_user_id, content_title:r.content_title, stream_url:r.stream_url, poster_url:r.poster_url, stream_variants:Array.isArray(r.stream_variants)?r.stream_variants:[], ...currentPlayback(r), expires_at:r.expires_at });
function validateVariants(value){if(!Array.isArray(value))return [];const seen=new Set();return value.slice(0,30).map(item=>({url:String(item?.url||''),quality:String(item?.quality||'Source').slice(0,40)})).filter(item=>{try{const u=new URL(item.url);if(!['http:','https:'].includes(u.protocol)||seen.has(item.url))return false;seen.add(item.url);return true;}catch{return false;}});}
async function member(partyId,userId) {
  const { rows } = await pool.query(`SELECT role FROM stark_party_members WHERE party_id=$1 AND user_id=$2 AND left_at IS NULL`,[partyId,userId]);
  return rows[0] || null;
}
async function profileDisplayName(req) {
  // Read the same canonical full_name used by the STARK Profile screen.
  // Use the signed-in user's JWT so Supabase Row Level Security remains in force.
  const cached = cacheGet(nameCache, req.user.id);
  if (cached) return cached;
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
      const name = data.full_name.trim().slice(0, 120);
      cacheSet(nameCache, req.user.id, name, Date.now() + NAME_TTL_MS);
      return name;
    }
  } catch (error) {
    console.warn('Could not read STARK profile display name; using auth metadata.', error?.message || error);
  }
  const metadata = req.user.user_metadata || {};
  const fallback = metadata.full_name || metadata.name || metadata.display_name || req.user.email?.split('@')[0] || 'Viewer';
  return String(fallback).trim().slice(0, 120) || 'Viewer';
}
async function getParty(id) { const { rows }=await pool.query('SELECT * FROM stark_parties WHERE id=$1 AND ended_at IS NULL AND expires_at>now()',[id]); return rows[0] || null; }
app.get('/health',(_req,res)=>res.json({ok:true,service:'stark-watch-party'}));
app.post('/api/party/create',auth,async(req,res)=>{
  try {
    const { title, streamUrl, posterUrl, streamVariants }=req.body || {};
    const displayName = await profileDisplayName(req);
    if (!title || typeof title!=='string' || !streamUrl || !/^https?:\/\//i.test(streamUrl)) return res.status(400).json({error:'A valid selected video is required.'});
    const code=randomBytes(4).toString('hex').toUpperCase();
    const position=Math.max(0,Math.min(Number(req.body?.position)||0,86400));
    const isPlaying=!!req.body?.isPlaying;
    const client=await pool.connect();
    try {
      await client.query('BEGIN');
      const {rows}=await client.query(
        `INSERT INTO stark_parties(invite_code,host_user_id,content_title,stream_url,poster_url,stream_variants,playback_position,is_playing,playback_updated_at)
         VALUES($1,$2,$3,$4,$5,$6::jsonb,$7,$8,now()) RETURNING *`,
        [code,req.user.id,title.slice(0,240),streamUrl,typeof posterUrl==='string'?posterUrl:null,JSON.stringify(validateVariants(streamVariants)),position,isPlaying]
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
  const displayName = await profileDisplayName(req);
  const client=await pool.connect();
  try {
    await client.query('BEGIN');
    const {rows}=await client.query('SELECT * FROM stark_parties WHERE invite_code=$1 AND ended_at IS NULL AND expires_at>now() FOR UPDATE',[code]);
    const p=rows[0];
    if(!p)throw Object.assign(new Error('Party not found or expired.'),{status:404});
    if(p.host_user_id===req.user.id){
      await client.query('COMMIT');
      return res.json({party:safeParty(p,true)});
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
app.get('/api/party/:id',auth,async(req,res)=>{try{const [p,me]=await Promise.all([getParty(req.params.id),member(req.params.id,req.user.id)]);if(!p)return res.status(404).json({error:'Party has ended.'});if(!me)return res.status(403).json({error:'You are not a member of this party.'});const displayName=await profileDisplayName(req);await pool.query(`UPDATE stark_party_members SET display_name=$3,last_seen_at=now() WHERE party_id=$1 AND user_id=$2 AND left_at IS NULL`,[p.id,req.user.id,displayName]);const [{rows:messages},{rows:members}]=await Promise.all([pool.query(`SELECT id,user_id,body,created_at FROM stark_party_messages WHERE party_id=$1 ORDER BY created_at DESC LIMIT 100`,[p.id]),pool.query(`SELECT user_id,role,display_name,last_seen_at FROM stark_party_members WHERE party_id=$1 AND left_at IS NULL AND last_seen_at>now()-interval '75 seconds' ORDER BY joined_at`,[p.id])]);res.json({party:safeParty(p,me.role==='host'),messages:messages.reverse(),members});}catch(e){console.error('party load failed',e);res.status(500).json({error:'Could not load party.'});}});
app.post('/api/party/:id/message',auth,async(req,res)=>{try{if(!await member(req.params.id,req.user.id))return res.status(403).json({error:'Not a party member.'});const body=String(req.body?.body||'').trim();if(!body||body.length>1000)return res.status(400).json({error:'Message must be 1–1000 characters.'});const {rows}=await pool.query(`INSERT INTO stark_party_messages(party_id,user_id,body) VALUES($1,$2,$3) RETURNING id,user_id,body,created_at`,[req.params.id,req.user.id,body]);broadcast(req.params.id,{type:'message',message:rows[0]});res.json({message:rows[0]});}catch(e){res.status(500).json({error:'Could not send message.'});}});
app.post('/api/party/:id/content',auth,async(req,res)=>{
  try {
    const m=await member(req.params.id,req.user.id);
    if(!m)return res.status(403).json({error:'Not a party member.'});
    if(m.role!=='host')return res.status(403).json({error:'Only the admin can change the room title or episode.'});
    const title=String(req.body?.title||'').trim();
    const streamUrl=String(req.body?.streamUrl||'').trim();
    if(!title||title.length>240||!/^https?:\/\//i.test(streamUrl))return res.status(400).json({error:'Choose a valid online movie or episode from the STARK catalogue.'});
    const variants=validateVariants(req.body?.streamVariants);
    const posterUrl=typeof req.body?.posterUrl==='string'?req.body.posterUrl.slice(0,2000):null;
    const isPlaying=!!req.body?.isPlaying;
    const {rows}=await pool.query(`UPDATE stark_parties SET content_title=$2,stream_url=$3,poster_url=$4,stream_variants=$5::jsonb,playback_position=0,is_playing=$6,playback_updated_at=now() WHERE id=$1 AND ended_at IS NULL AND expires_at>now() RETURNING *`,[req.params.id,title,streamUrl,posterUrl,JSON.stringify(variants),isPlaying]);
    if(!rows[0])return res.status(404).json({error:'Party has ended.'});
    cancelQueuedPersist(req.params.id);
    livePlaybackSnapshots.set(req.params.id,{playback_position:0,is_playing:isPlaying,server_time_ms:Date.now()});
    const party=safeParty(rows[0],true);
    broadcast(req.params.id,{type:'content',party:safeParty(rows[0],false)});
    res.json({party});
  } catch(e){console.error(e);res.status(500).json({error:'Could not change the room title.'});}
});
app.post('/api/party/:id/playback',auth,async(req,res)=>{try{const m=await member(req.params.id,req.user.id);if(!m)return res.status(403).json({error:'Not a party member.'});if(m.role!=='host')return res.status(403).json({error:'Only the host can control playback.'});const pos=Math.max(0,Math.min(Number(req.body?.position)||0,86400));const playing=!!req.body?.isPlaying;const {rows}=await pool.query(`UPDATE stark_parties SET playback_position=$2,is_playing=$3,playback_updated_at=now() WHERE id=$1 AND ended_at IS NULL RETURNING *`,[req.params.id,pos,playing]);if(!rows[0])return res.status(404).json({error:'Party has ended.'});cancelQueuedPersist(req.params.id);livePlaybackSnapshots.set(req.params.id,{playback_position:pos,is_playing:playing,server_time_ms:Date.now()});const party=safeParty(rows[0],false);broadcast(req.params.id,{type:'playback',party});res.json({party:safeParty(rows[0],m.role==='host')});}catch(e){res.status(500).json({error:'Could not synchronize playback.'});}});
app.post('/api/party/:id/heartbeat',auth,async(req,res)=>{try{const {rowCount}=await pool.query(`UPDATE stark_party_members SET last_seen_at=now() WHERE party_id=$1 AND user_id=$2 AND left_at IS NULL`,[req.params.id,req.user.id]);if(!rowCount)return res.status(403).json({error:'Not a party member.'});res.json({ok:true});}catch{res.status(500).json({error:'Heartbeat failed.'});}});
app.get('/api/party/:id/members',auth,async(req,res)=>{try{if(!await member(req.params.id,req.user.id))return res.status(403).json({error:'Not a party member.'});const {rows}=await pool.query(`SELECT user_id,role,display_name,last_seen_at FROM stark_party_members WHERE party_id=$1 AND left_at IS NULL AND last_seen_at>now()-interval '75 seconds' ORDER BY joined_at`,[req.params.id]);res.json({members:rows});}catch{res.status(500).json({error:'Could not load members.'});}});
app.post('/api/party/:id/leave',auth,async(req,res)=>{const id=req.params.id,client=await pool.connect();let ended=false,deleted=false;try{await client.query('BEGIN');const {rows:partyRows}=await client.query('SELECT id FROM stark_parties WHERE id=$1 FOR UPDATE',[id]);if(!partyRows.length){await client.query('COMMIT');return res.json({ok:true,deleted:true});}const {rows:members}=await client.query('SELECT role FROM stark_party_members WHERE party_id=$1 AND user_id=$2 AND left_at IS NULL FOR UPDATE',[id,req.user.id]);if(!members.length){await client.query('COMMIT');return res.json({ok:true});}if(members[0].role==='host'){await client.query('DELETE FROM stark_parties WHERE id=$1',[id]);ended=true;deleted=true;}else{await client.query('DELETE FROM stark_party_members WHERE party_id=$1 AND user_id=$2',[id,req.user.id]);const {rows:counts}=await client.query(`SELECT count(*)::int AS active FROM stark_party_members WHERE party_id=$1 AND left_at IS NULL AND last_seen_at>now()-interval '75 seconds'`,[id]);if(!counts[0]?.active){await client.query('DELETE FROM stark_parties WHERE id=$1',[id]);ended=true;deleted=true;}}await client.query('COMMIT');if(ended){broadcast(id,{type:'ended',reason:'The room has ended and its temporary data was deleted.'});closePartySockets(id,'Temporary room deleted');}else{closeUserSockets(id,req.user.id);broadcast(id,{type:'voice-end',from:req.user.id});broadcast(id,{type:'participants'});}res.json({ok:true,deleted});}catch(e){await client.query('ROLLBACK').catch(()=>{});console.error('leave room cleanup failed',e);res.status(500).json({error:'Could not leave party.'});}finally{client.release();}});

// Serve the STARK OTT website on this same Railway service/domain.
// Registered after the API routes so existing /api/* and /health endpoints keep priority.
app.use(express.static(frontendDir, { index: 'index.html' }));

wss.on('connection',ws=>{
  let userId=null,partyId=null,role=null;
  const authTimer=setTimeout(()=>ws.close(4401,'Authenticate first'),7000);
  ws.on('message',async raw=>{
    if(ws.readyState!==WebSocket.OPEN)return;
    try {
      const msg=JSON.parse(raw.toString());
      if(!userId){
        if(msg.type!=='auth'||!msg.token||!msg.partyId)throw new Error('Authentication required');
        const user=await verifyToken(msg.token);
        if(!user)throw new Error('Invalid session');
        const p=await getParty(msg.partyId);
        if(!p)throw new Error('Party unavailable');
        const m=await member(p.id,user.id);
        if(!m)throw new Error('Not a party member');
        userId=ws.userId=user.id;partyId=p.id;role=m.role;
        clearTimeout(authTimer);
        (sockets.get(partyId)||sockets.set(partyId,new Set()).get(partyId)).add(ws);
        ws.send(JSON.stringify({type:'ready',party:safeParty(p,m.role==='host')}));
        broadcast(partyId,{type:'participants'},ws);
        return;
      }

      if(msg.type==='time-ping'){
        const sent=Number(msg.client_send_ms);
        if(Number.isFinite(sent))ws.send(JSON.stringify({type:'time-pong',client_send_ms:sent,server_time_ms:Date.now()}));
        return;
      }

      if(msg.type==='playback'){
        if(role!=='host')throw new Error('Only the host can control playback.');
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
        queuePlaybackPersist(partyId,{...party,server_time_ms:serverTimeMs});
        broadcast(partyId,{type:'playback',party},ws);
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
const port=Number(process.env.PORT||3000);server.listen(port,'0.0.0.0',()=>console.log(`STARK Watch Party listening on ${port}`));
