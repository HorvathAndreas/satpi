(function(){
"use strict";
var $=function(i){return document.getElementById(i)};

/* the picture, and who received what */
var COLORS=["#ffb020","#20c6d6","#ff7ac0","#8fe3a0","#b79cff","#ff9d8a"],GAP="#0b1b40",list_=[],pass=null,view="all",kind=null;
function el(tag,text,cls){var e=document.createElement(tag);if(text!==undefined)e.textContent=text;if(cls)e.className=cls;return e}
function num(n){return n.toLocaleString("en-US")}
function when(t,o){return new Date(t).toLocaleString("en-GB",Object.assign({timeZone:"UTC"},o))}
function folder(){return"passes/"+pass.id+"/"}
function radios(box,name,options,value,change){
 box.querySelectorAll("label").forEach(function(l){l.remove()});
 options.forEach(function(o){
  var l=el("label"),r=el("input");r.type="radio";r.name=name;r.value=o[0];r.checked=o[0]===value;
  r.addEventListener("change",function(){change(o[0])});l.append(r,el("span",o[1]));box.append(l)})
}
function cells(){
 var c=$("cells"),p=pass,x=c.getContext("2d"),w=700,h=p.strips*4;
 c.width=w;c.height=h;x.clearRect(0,0,w,h);
 if(view==="all")return;
 var S=p.stations;
 for(var r=0;r<p.strips;r++){
  var bits=S.map(function(s){return parseInt(s.cells.substr(r*4,4),16)});
  for(var k=0;k<14;k++){
   var m=1<<(15-k),who=-1,n=0;
   bits.forEach(function(b,i){if(b&m){n++;who=i}});
   if(view==="share"){if(n!==1)continue;x.fillStyle=COLORS[who%COLORS.length]}
   else{var i=S.findIndex(function(s){return s.id===view});if(bits[i]&m)continue;x.fillStyle=GAP}
   var a=Math.round(p.edges[k]*w),b=Math.round(p.edges[k+1]*w);x.fillRect(a,r*4,b-a,4)
  }
 }
 c.style.mixBlendMode=view==="share"?"multiply":"normal";
}
function show(v){
 view=v;cells();
 var S=pass.stations,t,best=Math.max.apply(null,S.map(function(s){return s.frames}));
 if(v==="all")t=S.length>1?"Merged: "+num(pass.frames)+" frames. The best single station had "+num(best)+".":"Only "+S[0].id+" received this pass: "+num(pass.frames)+" frames.";
 else if(v==="share")t="Colored parts came from one station only. Everything else arrived more than once.";
 else{var s=S.find(function(s){return s.id===v});t=v+" on its own: "+num(s.frames)+" frames. The dark gaps are what it missed."}
 $("say").textContent=t
}
function picture(name){
 var q=pass.pictures.find(function(p){return p.name===name})||pass.pictures[0],i=$("picture");kind=q.name;
 $("stack").style.setProperty("--shape",q.width+"/"+q.height);
 i.src=folder()+q.preview+"?"+pass.version;i.alt=q.title+" picture from "+pass.satellite+", "+when(pass.start,{dateStyle:"long",timeStyle:"short"})+" UTC";
 $("stack").href=$("full").href=folder()+q.full;
 $("caption").textContent=q.title+" from "+pass.satellite+", "+when(pass.start,{day:"numeric",month:"long",year:"numeric",hour:"2-digit",minute:"2-digit"})+" UTC, "+q.width+" \u00d7 "+q.height+" pixels. Coastlines, borders and cities are computed from the orbit and drawn in. Gaps stay gaps: nothing is made up."
}
function open_(id,keep){
 var e=list_.find(function(p){return p.id===id})||list_[0];
 return fetch("passes/"+e.id+"/pass.json?"+e.version).then(function(r){return r.json()}).then(function(p){
  pass=p;p.version=e.version;
  var S=p.stations,many=S.length>1;
  radios($("who-views"),"v",(many?[["all",S.length===2?"Both, merged":"All "+S.length+", merged"],["share","Each station\u2019s share"]]:[["all","All frames"]]).concat(many?S.map(function(s){return[s.id,"Only "+s.id]}):[]),"all",show);
  radios($("pictures"),"k",p.pictures.map(function(q){return[q.name,q.title]}),p.pictures[0].name,picture);
  $("pictures").hidden=p.pictures.length<2;
  var bar=$("bar"),key=$("key");bar.textContent=key.textContent="";
  function row(color,label,n){var i=el("i");i.style.background=color;i.style.flex=n;if(n)bar.append(i);
   var l=el("li"),d=el("i");d.style.background=color;l.append(d,label,el("b",num(n)+" frames"));key.append(l)}
  if(many){S.forEach(function(s,i){row(COLORS[i%COLORS.length],"Only "+s.id,s.only)});row("#b9c5dc","More than one station",p.shared)}
  picture(p.pictures[0].name);show("all");
  document.querySelectorAll("#passes a").forEach(function(a){if(a.dataset.id===e.id)a.setAttribute("aria-current","true");else a.removeAttribute("aria-current")});
  if(!keep)$("pass").scrollIntoView()
 })
}
/* which part of the world? */
function home_region(){
 var z="";try{z=Intl.DateTimeFormat().resolvedOptions().timeZone||""}catch(e){}
 var a=z.split("/")[0];
 if(a==="America")return/Argentina|Sao_Paulo|Santiago|Punta|Bogota|Lima|Caracas|La_Paz|Asuncion|Montevideo|Guayaquil|Guyana|Paramaribo|Cayenne|Fortaleza|Recife|Bahia$|Belem|Manaus|Cuiaba|Campo_Grande|Porto_Velho|Boa_Vista|Rio_Branco|Maceio|Araguaina|Santarem|Noronha/.test(z)?"South America":"North America";
 return{Europe:"Europe",Atlantic:/Bermuda/.test(z)?"North America":"Europe",Africa:"Africa",Asia:"Asia",Indian:"Asia",Australia:"Oceania",Pacific:"Oceania",Antarctica:"Antarctica"}[a]||""
}
function in_region(l,g){return g==="all"?l:l.filter(function(p){return(p.regions||[]).indexOf(g)>=0})}
function best(l){
 var recent=l.filter(function(p){return Date.now()-new Date(p.start)<864e5});
 return(recent.length?recent:l.slice(0,1)).reduce(function(a,b){return b.frames>a.frames?b:a})
}
function latest(l){
 var u=$("passes");u.textContent="";
 l.forEach(function(p){
  var li=el("li"),a=el("a"),i=el("img");a.href="#"+p.id;a.dataset.id=p.id;i.loading="lazy";i.alt="";i.src="passes/"+p.id+"/"+p.main+"-small.webp?"+p.version;
  if(pass&&pass.id===p.id)a.setAttribute("aria-current","true");
  a.append(i,p.satellite,el("small",when(p.start,{day:"numeric",month:"short",hour:"2-digit",minute:"2-digit"})),el("small",p.complete+"%, "+(p.stations.length===1?p.stations[0]:p.stations.length+" stations")));
  a.addEventListener("click",function(e){e.preventDefault();history.replaceState(null,"","#"+p.id);open_(p.id)});li.append(a);u.append(li)});
 u.scrollLeft=0
}
fetch("data/passes.json",{cache:"no-cache"}).then(function(r){return r.json()}).then(function(l){
 list_=l;if(!l.length){$("caption").textContent="No pass has been received yet.";$("latest").hidden=true;return}
 var regions=[],g=home_region(),wanted=l.find(function(p){return p.id===location.hash.slice(1)});
 l.forEach(function(p){(p.regions||[]).forEach(function(x){if(regions.indexOf(x)<0)regions.push(x)})});regions.sort();
 try{g=localStorage.getItem("region")||g}catch(e){}
 if(regions.indexOf(g)<0||wanted&&in_region([wanted],g).length===0)g="all";
 $("regions").hidden=regions.length<2;
 radios($("regions"),"g",[["all","Everywhere"]].concat(regions.map(function(x){return[x,x]})),g,function(v){
  try{localStorage.setItem("region",v)}catch(e){}
  latest(in_region(l,v))});
 latest(in_region(l,g));
 return open_((wanted||best(in_region(l,g))).id,true)
}).catch(function(){$("caption").textContent="The pictures could not be loaded. Reload the page to try again."});

fetch("data/stations.json",{cache:"no-cache"}).then(function(r){return r.json()}).then(function(s){if(s.length>2)$("join").textContent=s.length+" stations online. Yours could be the next."}).catch(function(){});
})();
