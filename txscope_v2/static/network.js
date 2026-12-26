'use strict';
// Directed local neighborhood. Node colors carry status, never selection.
function drawNetwork(el,data,onOpen){
 const ns='http://www.w3.org/2000/svg',orb=data.kind==='orbitaal';
 const inc='#858d99',out='#39798a',other='#b4b8c2',pick='#39798a';
 const make=(tag,attrs={},txt)=>{const e=document.createElementNS(ns,tag);for(const [k,v] of Object.entries(attrs))e.setAttribute(k,v);if(txt!=null)e.textContent=txt;return e};
 el.innerHTML='<div class="graph-tools"><button title="Приблизить" type="button">+</button><button type="button" title="Отдалить">−</button><button type="button" title="Вписать граф">↺</button></div><div class="graph-hover" aria-live="polite">Наведите на узел или стрелку</div>';
 const hover=el.querySelector('.graph-hover');
 const svg=make('svg',{role:'img','aria-label':'Направленный граф окружения. Нажмите на узел для перехода.'});el.append(svg);
 const defs=make('defs');svg.append(defs);
 for(const [id,col] of [['incoming',inc],['outgoing',out],['other',other]]){
   const m=make('marker',{id,markerWidth:8,markerHeight:8,refX:6,refY:3,orient:'auto',markerUnits:'userSpaceOnUse',viewBox:'0 0 8 6'});
   m.append(make('path',{d:'M0 0 L8 3 L0 6Z',fill:col}));defs.append(m);
 }
 const groups=new Map(), pts=new Map([[data.root,{x:0,y:0}]]);
 for(const n of data.nodes)if(n.id!==data.root){const key=n.side+'-'+n.depth;if(!groups.has(key))groups.set(key,[]);groups.get(key).push(n)}
 const has2=data.nodes.some(n=>n.depth===2),rowMax=9,dist=has2?205:275;
 // Separate hop columns; extra columns extend away from center without overlap.
 for(const side of ['in','out']){
   let x=dist;const sign=side==='in'?-1:1;
   for(const depth of [1,2]){
     const list=groups.get(side+'-'+depth)||[];
     for(let c=0;c<Math.ceil(list.length/rowMax);c++){
       const col=list.slice(c*rowMax,(c+1)*rowMax);
       col.forEach((n,j)=>pts.set(n.id,{x:sign*x,y:(j-(col.length-1)/2)*51}));
       x+=120;
     }
     x+=90;
   }
 }
 const edges=make('g'), nodes=make('g');svg.append(edges,nodes);
 const maxsat=Math.max(1,...data.edges.map(e=>e.sat||0));
 const xs=[...pts.values()].map(p=>p.x),ys=[...pts.values()].map(p=>p.y);
 let bounds={x:Math.min(-340,...xs.map(x=>x-72)),y:Math.min(-230,...ys.map(y=>y-90)),w:0,h:0};
 bounds.w=Math.max(340,...xs.map(x=>x+72))-bounds.x;
 bounds.h=Math.max(230,...ys.map(y=>y+70))-bounds.y;
 const seen=new Set(data.edges.map(e=>e.src+':'+e.dst)), byId=new Map(data.nodes.map(n=>[n.id,n]));
 const money=s=>(s/1e8).toLocaleString('ru-RU',{maximumFractionDigits:8})+' BTC';
 const category={peer:'между сущностями',self:'внутренний поток',fee:'комиссия',mining:'выплата'};
 function tip(el,label){el.append(make('title',{},label));el.addEventListener('mouseenter',()=>hover.textContent=label);el.addEventListener('focus',()=>hover.textContent=label)}
 for(const e of data.edges){
  const a=pts.get(e.src),b=pts.get(e.dst);if(!a||!b)continue;
  const dir=e.dst===data.root?'incoming':e.src===data.root?'outgoing':'other',col=dir==='incoming'?inc:dir==='outgoing'?out:other;
  const sw=orb?1.4+3.1*Math.sqrt(e.sat/maxsat):1.6;
  let d;
  if(e.src===e.dst){d='M'+(a.x-8)+' '+(a.y-17)+' C '+(a.x-52)+' '+(a.y-65)+' '+(a.x+52)+' '+(a.y-65)+' '+(a.x+8)+' '+(a.y-17)}
  else{
   const dx=b.x-a.x,dy=b.y-a.y,len=Math.hypot(dx,dy)||1,ux=dx/len,uy=dy/len;
   const r1=e.src===data.root?24:12,r2=e.dst===data.root?27:14;
   let x1=a.x+ux*r1,y1=a.y+uy*r1,x2=b.x-ux*r2,y2=b.y-uy*r2;
   const bend=seen.has(e.dst+':'+e.src)?24:0,mx=(x1+x2)/2-uy*bend,my=(y1+y2)/2+ux*bend;
   d='M'+x1+' '+y1+' Q '+mx+' '+my+' '+x2+' '+y2;
  }
  const group=make('g',{class:'edge'});
  const path=make('path',{d,stroke:col,'stroke-width':sw,fill:'none','marker-end':'url(#'+dir+')',opacity:dir==='other'?.7:1});
  const hit=make('path',{d,stroke:'transparent','stroke-width':Math.max(14,sw+8),fill:'none',class:'edgehit',tabindex:'0','aria-label':'Связь '+e.src+' → '+e.dst});
  group.append(path,hit);
  const label=e.src+' → '+e.dst+(orb?' ('+money(e.sat)+', '+(category[e.kind]||'поток')+')':' ('+(byId.get(e.src)?.label||'?')+' → '+(byId.get(e.dst)?.label||'?')+')');
  tip(hit,label);hit.addEventListener('mouseenter',()=>path.setAttribute('stroke-width',sw+2));hit.addEventListener('mouseleave',()=>path.setAttribute('stroke-width',sw));
  edges.append(group);
 }
 for(const n of data.nodes){
  const p=pts.get(n.id),root=n.id===data.root,r=root?22:10;
  const color=orb?'#393b43':n.label==='illicit'?'#cf2142':n.label==='licit'?'#292b32':'#a7a9b1';
  const g=make('g',{class:'node',tabindex:'0',role:'button','aria-label':'Открыть ID '+n.id+(n.label?' ('+n.label+')':'')});
  if(root)g.append(make('circle',{cx:p.x,cy:p.y,r:r+5,fill:'none',stroke:pick,'stroke-width':2.5}));
  g.append(make('circle',{cx:p.x,cy:p.y,r,fill:color,stroke:'#fff','stroke-width':1.4}));
  // IDs on sparse graphs; large graphs keep root and illicit IDs, all other IDs on hover.
  if(data.nodes.length<=35||root||n.label==='illicit')g.append(make('text',{x:p.x,y:p.y+r+16,'text-anchor':'middle','font-size':root?13:11,'font-weight':root?700:500,fill:'#33353d',stroke:'#fafafb','stroke-width':3,'paint-order':'stroke'},String(n.id)));
  tip(g,'ID '+n.id+(n.label?' ('+n.label+', шаг '+n.step+')':'')+(root?' (выбранный узел)':''));
  g.addEventListener('click',e=>{e.stopPropagation();if(!moved)onOpen(n.id)});
  g.addEventListener('keydown',e=>{if(e.key==='Enter'||e.key===' '){e.preventDefault();onOpen(n.id)}});
  nodes.append(g);
 }
 let view={...bounds},pointer=null,moved=false;
 const paint=()=>svg.setAttribute('viewBox',[view.x,view.y,view.w,view.h].join(' '));
 function scale(f){const w=Math.max(bounds.w*.18,Math.min(bounds.w*2,view.w*f)),h=w*view.h/view.w;view={x:view.x+(view.w-w)/2,y:view.y+(view.h-h)/2,w,h};paint()}
 el.querySelectorAll('.graph-tools button').forEach((b,i)=>b.onclick=()=>i===2?(view={...bounds},paint()):scale(i===0?.8:1.25));
 svg.addEventListener('pointerdown',e=>{pointer={x:e.clientX,y:e.clientY,vx:view.x,vy:view.y};moved=false});
 svg.addEventListener('pointermove',e=>{if(!pointer)return;let dx=e.clientX-pointer.x,dy=e.clientY-pointer.y;if(Math.hypot(dx,dy)>3)moved=true;if(moved){const scale=Math.max(view.w/svg.clientWidth,view.h/svg.clientHeight);view.x=pointer.vx-dx*scale;view.y=pointer.vy-dy*scale;paint()}});
 svg.addEventListener('pointerup',()=>pointer=null);svg.addEventListener('pointerleave',()=>pointer=null);
 // Wheel zoom only when Ctrl is held; ordinary page scrolling remains available.
 svg.addEventListener('wheel',e=>{if(!e.ctrlKey)return;e.preventDefault();scale(e.deltaY<0?.88:1.14)},{passive:false});
 paint();
}
