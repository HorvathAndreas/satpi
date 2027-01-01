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
fetch("data/passes.json",{cache:"no-cache"}).then(function(r){return r.json()}).then(function(l){
 list_=l;if(!l.length){$("caption").textContent="No pass has been received yet.";$("latest").hidden=true;return}
 l.slice(0,24).forEach(function(p){
  var li=el("li"),a=el("a"),i=el("img");a.href="#"+p.id;a.dataset.id=p.id;i.loading="lazy";i.alt="";i.src="passes/"+p.id+"/"+p.main+"-small.webp?"+p.version;
  a.append(i,when(p.start,{day:"numeric",month:"short",hour:"2-digit",minute:"2-digit"}),el("small",p.satellite.slice(9)+", "+p.complete+"%"),el("small",p.stations.length===1?p.stations[0]:p.stations.length+" stations"));
  a.addEventListener("click",function(e){e.preventDefault();history.replaceState(null,"","#"+p.id);open_(p.id)});li.append(a);$("passes").append(li)});
 var wanted=l.find(function(p){return p.id===location.hash.slice(1)}),recent=l.filter(function(p){return Date.now()-new Date(p.start)<864e5}),best=(recent.length?recent:l.slice(0,1)).reduce(function(a,b){return b.frames>a.frames?b:a});
 return open_((wanted||best).id,true)
}).catch(function(){$("caption").textContent="The pictures could not be loaded. Reload the page to try again."});

/* live map */
var S=window.satellite,cv=$("map"),cx=cv.getContext("2d"),land="",sats=[],home=[47.6,9],stations=[],R=6371,D=Math.PI/180;
var C={land:"#31487f",sea:"#122450",hit:"#ffd84a",hitsea:"#6d6537",track:"#b9c5dc",you:"#ffffff"};
function pos(s,t){
 var p=S.propagate(s.rec,t);if(!p||!p.position)return null;
 var g=S.eciToGeodetic(p.position,S.gstime(t));
 return{lat:g.latitude/D,lon:g.longitude/D,alt:g.height}
}
function look(s,t,lat,lon){
 var p=S.propagate(s.rec,t);if(!p||!p.position)return -90;
 var e=S.eciToEcf(p.position,S.gstime(t));
 return S.ecfToLookAngles({latitude:lat*D,longitude:lon*D,height:.4},e).elevation/D
}
function draw(){
 var w=Math.round(cv.clientWidth*(window.devicePixelRatio||1));if(!w||!land)return;
 if(cv.width!==w){cv.width=w;cv.height=Math.round(w*80/180)}
 var k=w/180,now=new Date(),d=k*.68,P=sats.map(function(s){return pos(s,now)}),row0=3;
 cx.clearRect(0,0,cv.width,cv.height);
 var F=P.map(function(p){return p&&{s:Math.sin(p.lat*D),c:Math.cos(p.lat*D),lon:p.lon,m:R/(R+p.alt)}});
 for(var r=row0;r<row0+80;r++){
  var la=(89-2*r)*D,sl=Math.sin(la),cl=Math.cos(la);
  for(var c=0;c<180;c++){
   var lo=-179+2*c,L=(parseInt(land[r*45+(c>>2)],16)>>(3-(c&3)))&1,h=false;
   for(var i=0;i<F.length;i++)if(F[i]&&sl*F[i].s+cl*F[i].c*Math.cos((lo-F[i].lon)*D)>F[i].m)h=true;
   cx.fillStyle=h?(L?C.hit:C.hitsea):(L?C.land:C.sea);
   cx.fillRect(c*k,(r-row0)*k,d,d);
  }
 }
 function xy(lat,lon){return[(lon+180)/2*k,((90-lat)/2-row0)*k]}
 cx.lineWidth=Math.max(1,w/900);cx.strokeStyle=C.track;
 sats.forEach(function(s,i){
  cx.setLineDash(i?[w/180,w/220]:[]);cx.beginPath();var last=null;
  for(var m=0;m<=101;m++){var q=pos(s,new Date(+now+m*6e4));if(!q)continue;var a=xy(q.lat,q.lon);
   if(last===null||Math.abs(q.lon-last)>180)cx.moveTo(a[0],a[1]);else cx.lineTo(a[0],a[1]);last=q.lon}
  cx.stroke()});
 cx.setLineDash([]);
 var fs=Math.max(11*(window.devicePixelRatio||1),w/85);cx.font="600 "+fs+"px 'JetBrains Mono',monospace";cx.textBaseline="middle";
 function tag(t,x,y,bg,fg){var m=cx.measureText(t).width+fs*.8,l=x+m+fs>w?x-m-fs*.7:x+fs*.7;cx.fillStyle=bg;cx.fillRect(l,y-fs*.8,m,fs*1.6);cx.fillStyle=fg;cx.fillText(t,l+fs*.4,y+1)}
 stations.forEach(function(s){if(s.lat===undefined)return;var q=xy(s.lat,s.lon);cx.fillStyle="#fff";cx.fillRect(q[0]-k*.45,q[1]-k*.45,k*.9,k*.9)});
 var me=xy(home[0],home[1]);cx.strokeStyle=C.you;cx.lineWidth=Math.max(2,w/600);cx.strokeRect(me[0]-k*.9,me[1]-k*.9,k*1.8,k*1.8);
 P.forEach(function(p,i){if(!p)return;var a=xy(p.lat,p.lon);cx.fillStyle="#fff";cx.beginPath();cx.arc(a[0],a[1],k*.95,0,7);cx.fill();tag(sats[i].name.slice(9),a[0],a[1],"#fff","#0b1b40")});
 P.forEach(function(p,i){if(!p)return;$("s"+i).textContent=
  Math.abs(p.lat).toFixed(2)+(p.lat<0?" S  ":" N  ")+Math.abs(p.lon).toFixed(2)+(p.lon<0?" W  ":" E  ")+Math.round(p.alt)+" km up"});
}

/* next passes */
function passes(lat,lon){
 var t0=Date.now(),out=[];
 sats.forEach(function(s){
  var st=3e4,prev=look(s,new Date(t0),lat,lon),a=prev>0?t0:null,mx=prev,mt=t0;
  function cross(t){var l=t-st,h=t,up=look(s,new Date(h),lat,lon)>0;for(var i=0;i<12;i++){var m=(l+h)/2;if((look(s,new Date(m),lat,lon)>0)===up)h=m;else l=m}return h}
  for(var t=t0+st;t<t0+1008e5;t+=st){
   var e=look(s,new Date(t),lat,lon);
   if(e>0&&prev<=0){a=cross(t);mx=-90}
   if(e>0&&e>mx){mx=e;mt=t}
   if(e<=0&&prev>0){if(mx>=15&&a!==null)out.push({n:s.name,a:a,b:cross(t),e:mx,m:mt});a=null}
   prev=e}
 });
 return out.sort(function(x,y){return x.a-y.a}).slice(0,6)
}
function list(){
 var b=$("rows"),n=passes(home[0],home[1]);b.textContent="";
 n.forEach(function(p){var tr=document.createElement("tr"),d=new Date(p.a);
  [p.n.slice(9),d.toLocaleDateString("en-GB",{weekday:"short"})+" "+d.toLocaleTimeString("en-GB"),Math.round(p.e)+"\u00b0",Math.round((p.b-p.a)/6e4)+" min"]
  .forEach(function(x){var td=document.createElement("td");td.textContent=x;tr.appendChild(td)});b.appendChild(tr)});
 $("none").hidden=n.length>0
}
function go(la,lo,msg){
 if(!(Math.abs(la)<=90&&Math.abs(lo)<=180)){$("msg").textContent="Latitude goes from -90 to 90, longitude from -180 to 180.";return}
 home=[la,lo];$("msg").textContent=msg;list();draw()
}
$("where").addEventListener("submit",function(e){e.preventDefault();
 if($("lat").value===""||$("lon").value===""){$("msg").textContent="Enter both latitude and longitude.";return}
 go(+$("lat").value,+$("lon").value,"Passes for "+(+$("lat").value)+", "+(+$("lon").value)+".")});
$("geo").addEventListener("click",function(){
 if(!navigator.geolocation){$("msg").textContent="This browser cannot tell its location. Type your coordinates instead.";return}
 $("msg").textContent="Asking your browser\u2026";
 navigator.geolocation.getCurrentPosition(function(g){var a=+g.coords.latitude.toFixed(1),o=+g.coords.longitude.toFixed(1);$("lat").value=a;$("lon").value=o;go(a,o,"Passes for your place, rounded to about 10 km.")},
 function(){$("msg").textContent="Your browser did not share a location. Type your coordinates instead."},{timeout:15000})});

Promise.all([fetch("data/orbit.json",{cache:"no-cache"}).then(function(r){return r.json()}),fetch("data/land.txt").then(function(r){return r.text()}),document.fonts?document.fonts.load("600 12px 'JetBrains Mono'"):0]).then(function(a){
 land=a[1].trim();
 fetch("data/stations.json",{cache:"no-cache"}).then(function(r){return r.json()}).then(function(s){stations=s;if(s.length>2)$("join").textContent=s.length+" stations online. Yours could be the next.";draw()});
 sats=a[0].satellites.map(function(s){return{name:s.name,rec:S.twoline2satrec(s.l1,s.l2),l1:s.l1}});
 var ep=sats.map(function(s){return new Date(Date.UTC(2000+ +s.l1.substr(18,2),0,1)+(+s.l1.substr(20,12)-1)*864e5)});
 $("epoch").textContent=sats.map(function(s,i){return s.name.slice(9)+" from "+ep[i].toLocaleDateString("en-GB",{day:"numeric",month:"long",year:"numeric",timeZone:"UTC"})}).join(", ");
 list();draw();setInterval(function(){if(!document.hidden)draw()},1000);setInterval(list,3e5);addEventListener("resize",draw);
}).catch(function(){$("live").textContent="The orbit data could not be loaded. Reload the page to try again."});
})();
