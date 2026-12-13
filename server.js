import http from "node:http";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { WebSocketServer } from "ws";
import crypto from "node:crypto";

import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);
const publicDir = __dirname;
const mime = {".html":"text/html; charset=utf-8",".css":"text/css; charset=utf-8",".js":"text/javascript; charset=utf-8",".json":"application/json"};
const server = http.createServer((req,res) => {
  const pathname = decodeURIComponent(new URL(req.url, "http://localhost").pathname);
  const target = pathname === "/" ? path.join(publicDir,"index.html") : path.join(publicDir, pathname);
  if (!target.startsWith(publicDir)) { res.writeHead(403).end(); return; }
  fs.readFile(target,(err,data) => {
    if (err) { res.writeHead(404).end("Not found"); return; }
    res.writeHead(200,{"Content-Type":mime[path.extname(target)] || "application/octet-stream"}).end(data);
  });
});
const wss = new WebSocketServer({server});
const rooms = new Map();
const send = (ws,obj) => { if (ws.readyState === 1) ws.send(JSON.stringify(obj)); };
function broadcast(room,obj) { for (const c of room.clients) send(c,obj); }
function publicRoom(room) { return {code:room.code, players:[...room.players.values()].map(p=>({id:p.id,name:p.name,online:p.online}))}; }
wss.on("connection", ws => {
  ws.id = crypto.randomUUID(); ws.room = null;
  ws.on("message", raw => {
    let msg; try { msg = JSON.parse(raw.toString()); } catch { return send(ws,{type:"error",message:"Некорректный JSON"}); }
    if (msg.type === "create") {
      const code = crypto.randomBytes(3).toString("hex").toUpperCase();
      const room = {code,clients:new Set(),players:new Map(),state:{phase:"waiting"}};
      rooms.set(code,room); join(ws,room,msg.name); return;
    }
    if (msg.type === "join") {
      const room = rooms.get(String(msg.code||"").toUpperCase());
      if (!room) return send(ws,{type:"error",message:"Комната не найдена"});
      join(ws,room,msg.name); return;
    }
    if (msg.type === "presence" && ws.room) {
      const p=ws.room.players.get(ws.id); if (p) p.name=String(msg.name||"Игрок").slice(0,18);
      broadcast(ws.room,{type:"room",room:publicRoom(ws.room)});
    }
    if (msg.type === "leave") leave(ws);
    if (msg.type === "chat" && ws.room) {
      const p=ws.room.players.get(ws.id);
      broadcast(ws.room,{type:"chat",name:p?.name||"Игрок",text:String(msg.text||"").slice(0,240)});
    }
  });
  ws.on("close",()=>leave(ws));
});
function join(ws,room,name) {
  leave(ws); ws.room=room; room.clients.add(ws);
  room.players.set(ws.id,{id:ws.id,name:String(name||"Игрок").slice(0,18),online:true});
  send(ws,{type:"joined",id:ws.id,room:publicRoom(room)});
  broadcast(room,{type:"room",room:publicRoom(room)});
}
function leave(ws) {
  const room=ws.room; if(!room) return;
  room.clients.delete(ws); room.players.delete(ws.id); ws.room=null;
  broadcast(room,{type:"room",room:publicRoom(room)});
  if(room.players.size===0) rooms.delete(room.code);
}
server.listen(process.env.PORT||3000,()=>console.log(`Texas Hold'em Club: http://localhost:${process.env.PORT||3000}`));
