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
// The active Host/Admin controller is kept per room. New rooms default to the Host.
const activeControllers = new Map();
const youtubeSearchCache = new Map();
let youtubeClientPromise = null;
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
function closePartySockets(partyId, reason='Room closed'){activeControllers.delete(partyId);const pending=playbackPersistTimers.get(partyId);if(pending)clearTimeout(pending);playbackPersistTimers.delete(partyId);playbackSnapshots.delete(partyId);livePlaybackSnapshots.delete(partyId);const peers=[...(sockets.get(partyId)||[])];for(const ws of peers){try{if(ws.readyState===WebSocket.OPEN)ws.close(4000,String(reason).slice(0,120));}catch{}}sockets.delete(partyId);}
async function cleanupTemporaryParties(){try{const {rows}=await pool.query(`DELETE FROM stark_parties p WHERE p.ended_at IS NOT NULL OR p.expires_at<=now() RETURNING p.id`);for(const row of rows){broadcast(row.id,{type:'ended',reason:'This temporary room has expired.'});closePartySockets(row.id,'Temporary room expired');}}catch(e){console.error('temporary room cleanup failed',e);}}
const cleanupTimer=setInterval(cleanupTemporaryParties,60_000);cleanupTimer.unref();
const safeParty = (r, includeInviteCode=false) => ({ id:r.id, ...(includeInviteCode ? {invite_code:r.invite_code} : {}), host_user_id:r.host_user_id, content_title:r.content_title, stream_url:r.stream_url, poster_url:r.poster_url, stream_variants:Array.isArray(r.stream_variants)?r.stream_variants:[], playback_position:Number(r.playback_position), is_playing:r.is_playing, playback_updated_at:r.playback_updated_at, expires_at:r.expires_at });
function validateVariants(value){if(!Array.isArray(value))return [];const seen=new Set();return value.slice(0,30).map(item=>({url:String(item?.url||''),quality:String(item?.quality||'Source').slice(0,40)})).filter(item=>{try{const u=new URL(item.url);if(!['http:','https:'].includes(u.protocol)||seen.has(item.url))return false;seen.add(item.url);return true;}catch{return false;}});}
async function member(partyId,userId) {
  const { rows } = await pool.query(`SELECT role FROM stark_party_members WHERE party_id=$1 AND user_id=$2 AND left_at IS NULL`,[partyId,userId]);
  return rows[0] || null;
}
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
function partyController(partyId, hostUserId) { return activeControllers.get(partyId) || hostUserId || null; }
async function getYouTubeClient() {
  if (!youtubeClientPromise) {
    youtubeClientPromise = import('youtubei.js').then(({ Innertube }) => Innertube.create({ lang: 'en', location: 'IN' })).catch(error => {
      youtubeClientPromise = null;
      throw error;
    });
  }
  return youtubeClientPromise;
}
app.get('/api/video-search/youtube',auth,async(req,res)=>{
  const q=String(req.query.q||'').trim().slice(0,160);
  if(q.length<2)return res.status(400).json({error:'Enter at least 2 characters to search YouTube.'});
  const cacheKey=q.toLowerCase();
  const cached=youtubeSearchCache.get(cacheKey);
  if(cached&&cached.expiresAt>Date.now()){res.set('Cache-Control','private, max-age=60');return res.json({items:cached.items});}
  try{
    const yt=await getYouTubeClient();
    let timeoutId;
    let search;
    try {
      search=await Promise.race([yt.search(q,{type:'video'}),new Promise((_,reject)=>{timeoutId=setTimeout(()=>reject(new Error('YouTube search timed out. Please try again.')),15000);})]);
    } finally { if(timeoutId)clearTimeout(timeoutId); }
    const items=(Array.isArray(search?.items)?search.items:[]).filter(item=>item?.video_id||item?.id).slice(0,12).map(item=>{
      const titleValue=item.title?.text??item.title??'YouTube video';
      const channelValue=item.author?.name??item.author?.title??item.owner?.name??'';
      const thumbs=Array.isArray(item.thumbnails)?item.thumbnails:[];
      const thumbnail=thumbs.length?(thumbs[thumbs.length-1]?.url||thumbs[0]?.url||''):'';
      return {videoId:String(item.video_id||item.id),title:String(titleValue).slice(0,240),channel:String(channelValue).slice(0,120),thumbnail:String(thumbnail)};
    }).filter(item=>item.videoId);
    youtubeSearchCache.set(cacheKey,{items,expiresAt:Date.now()+10*60*1000});
    if(youtubeSearchCache.size>100){const oldest=youtubeSearchCache.keys().next().value;youtubeSearchCache.delete(oldest);}
    res.set('Cache-Control','private, max-age=60');
    res.json({items});
  }catch(e){
    const missing=String(e?.code||'').includes('ERR_MODULE_NOT_FOUND')||String(e?.message||'').includes('Cannot find package');
    console.error('Unofficial YouTube search failed:',e?.message||e);
    res.status(missing?503:502).json({error:missing?'Install the unofficial YouTube search dependency with: npm install youtubei.js':'YouTube search is temporarily unavailable. Please try again.'});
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
        activeControllers.set(existing.id,req.user.id);
        broadcast(existing.id,{type:'participants'});
        return res.json({party:{...safeParty(existing,true),role:'host',controllerUserId:req.user.id},reused:true});
      }
      const {rows}=await client.query(
        `INSERT INTO stark_parties(invite_code,host_user_id,content_title,stream_url,poster_url,stream_variants,playback_position,is_playing,playback_updated_at)
         VALUES($1,$2,$3,$4,$5,$6::jsonb,$7,$8,now()) RETURNING *`,
        [code,req.user.id,title,streamUrl,posterUrl,JSON.stringify(streamVariants),position,isPlaying]
      );
      const p=rows[0];
      await client.query(`INSERT INTO stark_party_members(party_id,user_id,role,display_name) VALUES($1,$2,'host',$3)`,[p.id,req.user.id,displayName]);
      await client.query('COMMIT');
      activeControllers.set(p.id,req.user.id);
      livePlaybackSnapshots.set(p.id,{playback_position:position,is_playing:isPlaying,server_time_ms:Date.now()});
      res.json({party:{...safeParty(p,true),role:'host',controllerUserId:req.user.id}});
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
      activeControllers.set(p.id,req.user.id);
      broadcast(p.id,{type:'participants'});
      return res.json({party:{...safeParty(p,true),role:'host',controllerUserId:req.user.id},reused:true});
    }
    const {rows:existing}=await client.query('SELECT * FROM stark_party_members WHERE party_id=$1 AND user_id=$2 AND left_at IS NULL',[p.id,req.user.id]);
    if(!existing.length){
      await client.query(`INSERT INTO stark_party_members(party_id,user_id,role,display_name) VALUES($1,$2,'guest',$3) ON CONFLICT(party_id,user_id) DO UPDATE SET role=CASE WHEN stark_party_members.role='admin' THEN 'admin' ELSE 'guest' END,display_name=EXCLUDED.display_name,joined_at=now(),last_seen_at=now(),left_at=NULL`,[p.id,req.user.id,displayName]);
    } else {
      await client.query(`UPDATE stark_party_members SET display_name=$3,last_seen_at=now() WHERE party_id=$1 AND user_id=$2`,[p.id,req.user.id,displayName]);
    }
    const {rows:joined}=await client.query('SELECT role FROM stark_party_members WHERE party_id=$1 AND user_id=$2 AND left_at IS NULL',[p.id,req.user.id]);
    const joinedRole=joined[0]?.role||'guest';
    await client.query('COMMIT');
    broadcast(p.id,{type:'participants'});
    res.json({party:{...safeParty(p,false),role:joinedRole,controllerUserId:partyController(p.id,p.host_user_id)}});
  } catch(e){
    await client.query('ROLLBACK').catch(()=>{});
    res.status(e.status||500).json({error:e.message||'Could not join party.'});
  } finally { client.release(); }
});
app.get('/api/party/:id',auth,async(req,res)=>{try{const p=await getParty(req.params.id);if(!p)return res.status(404).json({error:'Party has ended.'});const me=await member(p.id,req.user.id);if(!me)return res.status(403).json({error:'You are not a member of this party.'});const displayName=await profileDisplayName(req);await pool.query(`UPDATE stark_party_members SET display_name=$3,last_seen_at=now() WHERE party_id=$1 AND user_id=$2 AND left_at IS NULL`,[p.id,req.user.id,displayName]);const {rows:messages}=await pool.query(`SELECT id,user_id,body,created_at FROM stark_party_messages WHERE party_id=$1 ORDER BY created_at DESC LIMIT 100`,[p.id]);const {rows:members}=await pool.query(`SELECT user_id,role,display_name,last_seen_at FROM stark_party_members WHERE party_id=$1 AND left_at IS NULL AND last_seen_at>now()-interval '75 seconds' ORDER BY joined_at`,[p.id]);const controllerUserId=partyController(p.id,p.host_user_id);res.json({party:{...safeParty(p,me.role==='host'),role:me.role,controllerUserId},role:me.role,controllerUserId,messages:messages.reverse(),members});}catch(e){console.error('party load failed',e);res.status(500).json({error:'Could not load party.'});}});
app.post('/api/party/:id/message',auth,async(req,res)=>{try{if(!await member(req.params.id,req.user.id))return res.status(403).json({error:'Not a party member.'});const body=String(req.body?.body||'').trim();if(!body||body.length>1000)return res.status(400).json({error:'Message must be 1–1000 characters.'});const {rows}=await pool.query(`INSERT INTO stark_party_messages(party_id,user_id,body) VALUES($1,$2,$3) RETURNING id,user_id,body,created_at`,[req.params.id,req.user.id,body]);broadcast(req.params.id,{type:'message',message:rows[0]});res.json({message:rows[0]});}catch(e){res.status(500).json({error:'Could not send message.'});}});
app.post('/api/party/:id/content',auth,async(req,res)=>{
  try {
    const m=await member(req.params.id,req.user.id);
    if(!m)return res.status(403).json({error:'Not a party member.'});
    if(!['host','admin'].includes(m.role))return res.status(403).json({error:'Only the Host or an Admin can change the room title or episode.'});
    const title=String(req.body?.title||'').trim();
    const streamUrl=String(req.body?.streamUrl||'').trim();
    if(!title||title.length>240||!/^https?:\/\//i.test(streamUrl))return res.status(400).json({error:'Choose a valid online movie or episode from the STARK catalogue.'});
    const variants=validateVariants(req.body?.streamVariants);
    const posterUrl=typeof req.body?.posterUrl==='string'?req.body.posterUrl.slice(0,2000):null;
    const isPlaying=!!req.body?.isPlaying;
    const {rows}=await pool.query(`UPDATE stark_parties SET content_title=$2,stream_url=$3,poster_url=$4,stream_variants=$5::jsonb,playback_position=0,is_playing=$6,playback_updated_at=now() WHERE id=$1 AND ended_at IS NULL AND expires_at>now() RETURNING *`,[req.params.id,title,streamUrl,posterUrl,JSON.stringify(variants),isPlaying]);
    if(!rows[0])return res.status(404).json({error:'Party has ended.'});
    livePlaybackSnapshots.set(req.params.id,{playback_position:0,is_playing:isPlaying,server_time_ms:Date.now()});
    activeControllers.set(req.params.id,req.user.id);
    const controllerUserId=req.user.id;
    const party={...safeParty(rows[0],m.role==='host'),role:m.role,controllerUserId};
    broadcast(req.params.id,{type:'content',party:{...safeParty(rows[0],false),controllerUserId},controllerUserId,from:req.user.id});
    res.json({party,controllerUserId});
  } catch(e){console.error(e);res.status(500).json({error:'Could not change the room title.'});}
});
app.post('/api/party/:id/playback',auth,async(req,res)=>{try{const m=await member(req.params.id,req.user.id);if(!m)return res.status(403).json({error:'Not a party member.'});if(!['host','admin'].includes(m.role))return res.status(403).json({error:'Only the Host or an Admin can control playback.'});const pos=Math.max(0,Math.min(Number(req.body?.position)||0,86400));const playing=!!req.body?.isPlaying;const {rows}=await pool.query(`UPDATE stark_parties SET playback_position=$2,is_playing=$3,playback_updated_at=now() WHERE id=$1 AND ended_at IS NULL RETURNING *`,[req.params.id,pos,playing]);if(!rows[0])return res.status(404).json({error:'Party has ended.'});livePlaybackSnapshots.set(req.params.id,{playback_position:pos,is_playing:playing,server_time_ms:Date.now()});activeControllers.set(req.params.id,req.user.id);const controllerUserId=req.user.id;const party={...safeParty(rows[0],false),controllerUserId};broadcast(req.params.id,{type:'playback',party,controllerUserId,from:req.user.id});res.json({party:{...safeParty(rows[0],m.role==='host'),role:m.role,controllerUserId},controllerUserId});}catch(e){res.status(500).json({error:'Could not synchronize playback.'});}});
app.post('/api/party/:id/admin',auth,async(req,res)=>{
  const partyId=req.params.id;
  const targetUserId=String(req.body?.userId||'').trim();
  const action=String(req.body?.action||'').trim().toLowerCase();
  if(!targetUserId||targetUserId.length>128)return res.status(400).json({error:'Choose a valid room member.'});
  if(!['grant','revoke'].includes(action))return res.status(400).json({error:'Action must be grant or revoke.'});
  try{
    const p=await getParty(partyId);
    if(!p)return res.status(404).json({error:'Party has ended.'});
    const actor=await member(partyId,req.user.id);
    if(p.host_user_id!==req.user.id||actor?.role!=='host')return res.status(403).json({error:'Only the room Host can grant or remove Admin access.'});
    if(targetUserId===p.host_user_id)return res.status(400).json({error:'The Host role cannot be changed.'});
    const nextRole=action==='grant'?'admin':'guest';
    const {rows}=await pool.query(`UPDATE stark_party_members SET role=$3 WHERE party_id=$1 AND user_id=$2 AND left_at IS NULL RETURNING user_id,role,display_name,last_seen_at`,[partyId,targetUserId,nextRole]);
    if(!rows[0])return res.status(404).json({error:'That member is no longer in this room.'});
    let controllerUserId=partyController(partyId,p.host_user_id);
    if(action==='revoke'&&controllerUserId===targetUserId){
      controllerUserId=p.host_user_id;
      activeControllers.set(partyId,controllerUserId);
      broadcast(partyId,{type:'controller',controllerUserId});
    }
    // Force a permission refresh so existing WebSocket sessions cannot keep stale Admin rights.
    for(const ws of sockets.get(partyId)||[]){
      if(ws._starkUserId===targetUserId){
        try{if(ws.readyState===WebSocket.OPEN)ws.close(4001,'Party permissions changed');}catch{}
      }
    }
    broadcast(partyId,{type:'participants'});
    res.json({member:rows[0],controllerUserId});
  }catch(e){
    console.error('party admin update failed',e);
    res.status(500).json({error:'Could not change Admin access.'});
  }
});
app.post('/api/party/:id/heartbeat',auth,async(req,res)=>{try{const {rowCount}=await pool.query(`UPDATE stark_party_members SET last_seen_at=now() WHERE party_id=$1 AND user_id=$2 AND left_at IS NULL`,[req.params.id,req.user.id]);if(!rowCount)return res.status(403).json({error:'Not a party member.'});res.json({ok:true});}catch{res.status(500).json({error:'Heartbeat failed.'});}});
app.get('/api/party/:id/members',auth,async(req,res)=>{try{if(!await member(req.params.id,req.user.id))return res.status(403).json({error:'Not a party member.'});const {rows}=await pool.query(`SELECT user_id,role,display_name,last_seen_at FROM stark_party_members WHERE party_id=$1 AND left_at IS NULL AND last_seen_at>now()-interval '75 seconds' ORDER BY joined_at`,[req.params.id]);res.json({members:rows});}catch{res.status(500).json({error:'Could not load members.'});}});
app.post('/api/party/:id/leave',auth,async(req,res)=>{
  const id=req.params.id,client=await pool.connect();
  try{
    await client.query('BEGIN');
    const {rows:partyRows}=await client.query('SELECT id FROM stark_parties WHERE id=$1 FOR UPDATE',[id]);
    if(!partyRows.length){await client.query('COMMIT');return res.json({ok:true,deleted:true});}
    const {rows:members}=await client.query('SELECT role FROM stark_party_members WHERE party_id=$1 AND user_id=$2 AND left_at IS NULL FOR UPDATE',[id,req.user.id]);
    if(!members.length){await client.query('COMMIT');return res.json({ok:true});}
    if(members[0].role==='host'){
      // Mark the host as away, but preserve the room and invite code so the
      // same host can reopen it from Recent Rooms before its normal expiry.
      await client.query('UPDATE stark_party_members SET left_at=now() WHERE party_id=$1 AND user_id=$2',[id,req.user.id]);
    }else if(members[0].role==='admin'){
      await client.query('UPDATE stark_party_members SET left_at=now() WHERE party_id=$1 AND user_id=$2',[id,req.user.id]);
      if(partyController(id,null)===req.user.id){
        const {rows:hostRows}=await client.query('SELECT host_user_id FROM stark_parties WHERE id=$1',[id]);
        const nextController=hostRows[0]?.host_user_id||null;
        if(nextController){activeControllers.set(id,nextController);broadcast(id,{type:'controller',controllerUserId:nextController});}
      }
    }else{
      await client.query('DELETE FROM stark_party_members WHERE party_id=$1 AND user_id=$2',[id,req.user.id]);
    }
    await client.query('COMMIT');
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
        userId=data.user.id;partyId=p.id;role=m.role;ws._starkUserId=userId;
        if(!activeControllers.has(partyId))activeControllers.set(partyId,p.host_user_id);
        clearTimeout(authTimer);
        (sockets.get(partyId)||sockets.set(partyId,new Set()).get(partyId)).add(ws);
        const controllerUserId=partyController(partyId,p.host_user_id);
        const readyParty={...safeParty(p,m.role==='host'),role:m.role,controllerUserId};
        const liveSnapshot=livePlaybackSnapshots.get(partyId);
        if(liveSnapshot&&Date.now()-liveSnapshot.server_time_ms<5000){
          readyParty.playback_position=liveSnapshot.playback_position;
          readyParty.is_playing=liveSnapshot.is_playing;
          readyParty.playback_updated_at=new Date(liveSnapshot.server_time_ms).toISOString();
        }
        ws.send(JSON.stringify({type:'ready',party:readyParty,role:m.role,controllerUserId}));
        broadcast(partyId,{type:'participants'},ws);
        return;
      }

      if(msg.type==='time-ping'){
        const sent=Number(msg.client_send_ms);
        if(Number.isFinite(sent))ws.send(JSON.stringify({type:'time-pong',client_send_ms:sent,server_time_ms:Date.now()}));
        return;
      }

      if(msg.type==='playback'){
        if(!['host','admin'].includes(role))throw new Error('Only the Host or an Admin can control playback.');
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
        activeControllers.set(partyId,userId);
        queuePlaybackPersist(partyId,{...party,server_time_ms:serverTimeMs});
        broadcast(partyId,{type:'playback',party,controllerUserId:userId,from:userId},ws);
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
